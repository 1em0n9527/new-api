package relay

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	appconstant "github.com/QuantumNous/new-api/constant"
	appdto "github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/middleware"
	appmodel "github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	"github.com/QuantumNous/new-api/pkg/wsmanager"
	relaychannel "github.com/QuantumNous/new-api/relay/channel"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const (
	liveStartTimeout = 30 * time.Second
	liveWriteTimeout = 10 * time.Second
	// OpenAI may take up to 15 seconds to confirm session.close with the final
	// voice usage.
	liveCloseTimeout = 15 * time.Second
	// A caller that lost power leaves its TCP connection open, and every such
	// minute would be billed, so callers have to answer pings.
	livePingInterval  = 20 * time.Second
	liveClientTimeout = 60 * time.Second
	// liveUsageLead bounds how far the reported voice seconds may run ahead of
	// the time the gateway measured.
	liveUsageLead = 60
	// The delegated prompt is assembled by OpenAI and unknown here until the
	// response reports its usage; this many tokens are reserved for it.
	liveBackendPromptEstimate = 2000
)

type liveObject = map[string]common.RawMessage

type liveFrame struct {
	kind int
	body []byte
	err  error
}

// liveBackendResponse is one delegated Responses call with its own charge.
type liveBackendResponse struct {
	id          string
	info        *relaycommon.RelayInfo
	accumulator *service.ResponsesUsageAccumulator
}

// liveSession relays one GPT-Live conversation. A single goroutine owns every
// field, writes both sockets and does all billing; the socket readers only
// hand frames over.
type liveSession struct {
	c       *gin.Context
	client  *websocket.Conn
	target  *websocket.Conn
	info    *relaycommon.RelayInfo
	billing *service.LiveBilling

	clientGone bool
	closing    bool
	closeTimer *time.Timer
	stopErr    *types.NewAPIError

	startedAt       time.Time
	reportedSeconds float64
	finalUsage      bool

	// delegation holds the current delegation.responses settings, and
	// backendModels the requested name of every upstream name they had.
	delegation    liveObject
	backendModel  string
	backendModels map[string]string
	responses     map[string]*liveBackendResponse
	// activeResponse is the latest response of a delegation; only some nested
	// events carry the response ID.
	activeResponse map[string]string
	settled        map[string]bool
}

// LiveWebSocketHelper serves a GPT-Live session. Errors reach the client as
// Live error events; the returned error is for the server log.
func LiveWebSocketHelper(c *gin.Context, client *websocket.Conn) *types.NewAPIError {
	maxMB := appconstant.MaxRequestBodyMB
	if maxMB <= 0 {
		maxMB = 128
	}
	client.SetReadLimit(int64(maxMB) << 20)
	s := &liveSession{c: c, client: client,
		backendModels:  map[string]string{},
		responses:      map[string]*liveBackendResponse{},
		activeResponse: map[string]string{},
		settled:        map[string]bool{},
	}

	_ = client.SetReadDeadline(time.Now().Add(liveStartTimeout))
	_, message, err := client.ReadMessage()
	if err != nil {
		return nil
	}
	event := liveObject{}
	if err = common.Unmarshal(message, &event); err != nil {
		err = errors.New("the first message must be a JSON session.start event")
	}
	apiErr := newLiveRequestError(err)
	if err == nil {
		apiErr = s.start(event)
	}
	if apiErr != nil {
		if s.target != nil {
			_ = s.target.Close()
		}
		if s.info != nil {
			apiErr = RefundFailedRequestBilling(c, s.info, apiErr)
		}
		s.sendError(liveString(event, "event_id"), apiErr)
		s.closeClient(websocket.ClosePolicyViolation)
		return apiErr
	}
	s.run()
	return s.stopErr
}

func newLiveRequestError(err error) *types.NewAPIError {
	if err == nil {
		return nil
	}
	return types.NewErrorWithStatusCode(err, types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry())
}

func liveString(object liveObject, key string) string {
	var value string
	_ = common.Unmarshal(object[key], &value)
	return value
}

// liveChild decodes a nested object. The result is nil when the key is absent
// or null.
func liveChild(object liveObject, key string) (liveObject, error) {
	raw, ok := object[key]
	if !ok {
		return nil, nil
	}
	var child liveObject
	if err := common.Unmarshal(raw, &child); err != nil {
		return nil, fmt.Errorf("%s must be an object", key)
	}
	return child, nil
}

func setLiveValue(object liveObject, key string, value any) error {
	raw, err := common.Marshal(value)
	if err == nil {
		object[key] = raw
	}
	return err
}

// start selects a channel for the model in session.start, reserves the first
// voice minute, connects upstream and forwards the event.
func (s *liveSession) start(event liveObject) *types.NewAPIError {
	c := s.c
	if liveString(event, "type") != "session.start" {
		return newLiveRequestError(errors.New("the first event must be session.start"))
	}
	session, err := liveChild(event, "session")
	if err != nil {
		return newLiveRequestError(err)
	}
	modelName := liveString(session, "model")
	if modelName == "" {
		return newLiveRequestError(errors.New("session.model is required"))
	}
	common.SetContextKey(c, appconstant.ContextKeyOriginalModel, modelName)
	if apiErr := checkResponsesWSModelAccess(c, modelName); apiErr != nil {
		return apiErr
	}
	service.GetChannelConstraints(c).AddFilter(appdto.ChannelFilter{Kind: appdto.FilterRequestPath, RequestPath: c.Request.URL.Path})

	policy := service.RequestPolicy(c)
	retry := &service.RetryParam{Ctx: c, TokenGroup: common.GetContextKeyString(c, appconstant.ContextKeyUsingGroup), ModelName: modelName, RequestPath: c.Request.URL.Path, Retry: common.GetPointer(0)}
	for ; ; retry.IncreaseRetry() {
		channel, apiErr := s.selectChannel(modelName, retry)
		if apiErr != nil {
			return apiErr
		}
		service.AppendUsedChannel(c, channel.Id)
		if s.info == nil {
			s.info = relaycommon.GenRelayInfoResponses(c, &dto.OpenAIResponsesRequest{Model: modelName})
			s.info.IsStream = true
			s.info.RequestURLPath = "/v1/live/sessions"
		}
		s.info.RetryIndex = retry.GetRetry()
		s.info.InitChannelMeta(c)
		if s.info.ChannelType != appconstant.ChannelTypeOpenAI {
			return newLiveRequestError(fmt.Errorf("channel #%d cannot serve GPT-Live; only OpenAI channels can", channel.Id))
		}
		if err = helper.ModelMappedHelper(c, s.info, nil); err != nil {
			return types.NewError(err, types.ErrorCodeChannelModelMappedError, types.ErrOptionWithSkipRetry())
		}
		groupRatio := helper.HandleGroupRatio(c, s.info)
		if s.billing == nil {
			if s.billing, err = service.NewLiveBilling(s.info, groupRatio); err != nil {
				return types.NewError(err, types.ErrorCodeModelPriceError, types.ErrOptionWithStatusCode(http.StatusBadRequest), types.ErrOptionWithSkipRetry())
			}
			if apiErr = s.billing.Cover(c, 0); apiErr != nil {
				return apiErr
			}
		} else {
			s.info.PriceData.GroupRatioInfo = groupRatio
		}
		policy.BeginAttempt(channel, s.info.UsingGroup)

		payload, apiErr := s.startPayload(event, session)
		if apiErr != nil {
			return apiErr
		}
		adaptor := GetAdaptor(s.info.ApiType)
		adaptor.Init(s.info)
		target, dialErr := relaychannel.DoWssRequest(adaptor, c, s.info, nil)
		if dialErr == nil {
			s.target = target
			service.RecordChannelAffinity(c, channel.Id)
			if err = s.writeTarget(payload); err != nil {
				return types.NewError(err, types.ErrorCodeDoRequestFailed, types.ErrOptionWithSkipRetry())
			}
			return nil
		}
		apiErr = service.NormalizeViolationFeeError(types.NewError(dialErr, types.ErrorCodeDoRequestFailed))
		service.ResetStatusCode(apiErr, c.GetString("status_code_mapping"))
		s.info.LastError = apiErr
		decision := service.DecideRelayRetry(c, apiErr, common.RetryTimes-retry.GetRetry())
		service.RecordPolicyFailure(c, channel.Id, apiErr, decision)
		service.ProcessChannelError(c, *types.NewChannelError(channel.Id, channel.Type, channel.Name, channel.ChannelInfo.IsMultiKey, s.info.ApiKey, channel.GetAutoBan()), apiErr, s.info)
		if decision.Action != "retry" || retry.GetRetry() >= common.RetryTimes {
			return apiErr
		}
	}
}

func (s *liveSession) selectChannel(modelName string, retry *service.RetryParam) (*appmodel.Channel, *types.NewAPIError) {
	channel, _, selectErr := service.SelectChannelForRequest(s.c, modelName, retry)
	if selectErr != nil {
		message := selectErr.Message
		if selectErr.MessageID != "" {
			message = i18n.T(s.c, selectErr.MessageID, selectErr.Params)
		}
		code := selectErr.Code
		if code == "" {
			code = types.ErrorCodeGetChannelFailed
		}
		return nil, types.NewErrorWithStatusCode(errors.New(message), code, selectErr.StatusCode, types.ErrOptionWithSkipRetry())
	}
	if apiErr := middleware.SetupContextForSelectedChannel(s.c, channel, modelName); apiErr != nil {
		return nil, apiErr
	}
	return channel, nil
}

// startPayload is session.start with the upstream names of its models. The
// client's event stays as it is, because a retry maps the names for another
// channel.
func (s *liveSession) startPayload(event, session liveObject) ([]byte, *types.NewAPIError) {
	event, session = maps.Clone(event), maps.Clone(session)
	s.delegation = nil
	if err := setLiveValue(session, "model", s.info.UpstreamModelName); err != nil {
		return nil, newLiveRequestError(err)
	}
	delegation, err := liveChild(session, "delegation")
	if err != nil {
		return nil, newLiveRequestError(err)
	}
	mode := liveString(delegation, "type")
	if delegation != nil && mode != "client" && mode != "responses" {
		return nil, newLiveRequestError(errors.New("session.delegation.type must be client or responses"))
	}
	if mode == "responses" {
		settings, err := liveChild(delegation, "responses")
		if err != nil {
			return nil, newLiveRequestError(err)
		}
		if apiErr := s.applyDelegation(settings); apiErr != nil {
			return nil, apiErr
		}
		if err = setLiveValue(delegation, "responses", s.delegation); err != nil {
			return nil, newLiveRequestError(err)
		}
	}
	if delegation != nil {
		if err = setLiveValue(session, "delegation", delegation); err != nil {
			return nil, newLiveRequestError(err)
		}
	}
	if err = setLiveValue(event, "session", session); err != nil {
		return nil, newLiveRequestError(err)
	}
	payload, err := common.Marshal(event)
	return payload, newLiveRequestError(err)
}

// applyDelegation merges backend settings into the current ones. The backend
// model spends the caller's balance too, so it has to be one that the token
// may use, that the channel serves and that has a price.
func (s *liveSession) applyDelegation(settings liveObject) *types.NewAPIError {
	modelName := s.backendModel
	if _, changed := settings["model"]; changed || s.delegation == nil {
		modelName = liveString(settings, "model")
	}
	if modelName == "" {
		return newLiveRequestError(errors.New("delegation.responses.model is required"))
	}
	if apiErr := checkResponsesWSModelAccess(s.c, modelName); apiErr != nil {
		return apiErr
	}
	if !appmodel.IsChannelEnabledForGroupModel(s.info.UsingGroup, modelName, s.info.ChannelId) {
		return types.NewErrorWithStatusCode(fmt.Errorf("the backend model %s is not enabled on the channel of this session", modelName), types.ErrorCodeAccessDenied, http.StatusForbidden, types.ErrOptionWithSkipRetry())
	}
	merged := liveObject{}
	maps.Copy(merged, s.delegation)
	maps.Copy(merged, settings)
	info, apiErr := s.backendInfo(modelName, merged)
	if apiErr != nil {
		return apiErr
	}
	if err := setLiveValue(merged, "model", info.UpstreamModelName); err != nil {
		return newLiveRequestError(err)
	}
	if _, sent := settings["model"]; sent {
		settings["model"] = merged["model"]
	}
	s.delegation = merged
	s.backendModel = modelName
	s.backendModels[info.UpstreamModelName] = modelName
	return nil
}

// backendInfo prices one delegated response of modelName.
func (s *liveSession) backendInfo(modelName string, settings liveObject) (*relaycommon.RelayInfo, *types.NewAPIError) {
	request := &dto.OpenAIResponsesRequest{Model: modelName, Tools: settings["tools"]}
	info := relaycommon.GenRelayInfoResponses(s.c, request)
	info.OriginModelName = modelName
	info.IsStream = true
	info.StartTime = time.Now()
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.InitChannelMeta(s.c)
	info.UpstreamModelName = modelName
	if err := helper.ModelMappedHelper(s.c, info, nil); err != nil {
		return nil, types.NewError(err, types.ErrorCodeChannelModelMappedError, types.ErrOptionWithSkipRetry())
	}
	GetAdaptor(info.ApiType).Init(info)
	body, err := common.Marshal(settings)
	if err != nil {
		return nil, newLiveRequestError(err)
	}
	// Price expressions may read settings such as service_tier.
	info.BillingRequestInput = &billingexpr.RequestInput{Body: body}
	info.SetEstimatePromptTokens(liveBackendPromptEstimate)
	if _, err = helper.ModelPriceHelper(s.c, info, liveBackendPromptEstimate, &types.TokenCountMeta{TokenType: types.TokenTypeTokenizer}); err != nil {
		return nil, types.NewError(err, types.ErrorCodeModelPriceError, types.ErrOptionWithStatusCode(http.StatusBadRequest), types.ErrOptionWithSkipRetry())
	}
	return info, nil
}

func (s *liveSession) run() {
	done := make(chan struct{})
	defer close(done)
	defer s.target.Close()
	policyClose := make(chan string, 1)
	defer wsmanager.Register(s.info.ChannelId, wsmanager.KindLive, func(reason string) {
		select {
		case policyClose <- reason:
		default:
		}
	})()

	_ = s.client.SetReadDeadline(time.Now().Add(liveClientTimeout))
	s.client.SetPongHandler(func(string) error {
		return s.client.SetReadDeadline(time.Now().Add(liveClientTimeout))
	})
	fromClient, fromTarget := make(chan liveFrame, 64), make(chan liveFrame, 64)
	go readLiveFrames(s.client, liveClientTimeout, fromClient, done)
	go readLiveFrames(s.target, 0, fromTarget, done)

	s.closeTimer = time.NewTimer(time.Hour)
	s.closeTimer.Stop()
	defer s.closeTimer.Stop()
	second := time.NewTicker(time.Second)
	defer second.Stop()
	ping := time.NewTicker(livePingInterval)
	defer ping.Stop()

	for ended := false; !ended; {
		select {
		case frame := <-fromClient:
			if frame.err != nil {
				fromClient = nil
				s.clientGone = true
				s.beginClose(nil)
				continue
			}
			s.handleClient(frame)
		case frame := <-fromTarget:
			ended = frame.err != nil || s.handleTarget(frame)
		case reason := <-policyClose:
			s.beginClose(types.NewErrorWithStatusCode(errors.New(reason), types.ErrorCodeAccessDenied, http.StatusForbidden, types.ErrOptionWithSkipRetry()))
		case <-second.C:
			s.coverUsage()
		case <-ping.C:
			if !s.clientGone {
				_ = s.client.WriteControl(websocket.PingMessage, nil, time.Now().Add(liveWriteTimeout))
			}
		case <-s.closeTimer.C:
			ended = true
		}
	}
	s.settle()
	if s.stopErr != nil {
		s.closeClient(websocket.ClosePolicyViolation)
	} else {
		s.closeClient(websocket.CloseNormalClosure)
	}
}

func readLiveFrames(ws *websocket.Conn, timeout time.Duration, frames chan<- liveFrame, done <-chan struct{}) {
	for {
		kind, body, err := ws.ReadMessage()
		if err == nil && timeout > 0 {
			err = ws.SetReadDeadline(time.Now().Add(timeout))
		}
		select {
		case frames <- liveFrame{kind: kind, body: body, err: err}:
		case <-done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (s *liveSession) handleClient(frame liveFrame) {
	if s.closing {
		return
	}
	// Every event is decoded and encoded again, so upstream can only read what
	// was checked here, whatever duplicate keys the client sent.
	event := liveObject{}
	if frame.kind != websocket.TextMessage || common.Unmarshal(frame.body, &event) != nil {
		s.sendError("", newLiveRequestError(errors.New("events must be JSON objects in text frames")))
		return
	}
	eventID := liveString(event, "event_id")
	switch eventType := liveString(event, "type"); eventType {
	case "":
		s.sendError(eventID, newLiveRequestError(errors.New("type is required")))
		return
	case "session.start":
		s.sendError(eventID, newLiveRequestError(errors.New("the session has already started")))
		return
	case "session.update":
		if apiErr := s.updateSession(event); apiErr != nil {
			s.sendError(eventID, apiErr)
			return
		}
	case "session.close":
		s.closing = true
		s.closeTimer.Reset(liveCloseTimeout)
	}
	body, err := common.Marshal(event)
	if err != nil {
		s.sendError(eventID, newLiveRequestError(err))
		return
	}
	if err = s.writeTarget(body); err != nil {
		// The reader of the upstream socket reports its end.
		_ = s.target.Close()
	}
}

func (s *liveSession) updateSession(event liveObject) *types.NewAPIError {
	session, err := liveChild(event, "session")
	if err != nil {
		return newLiveRequestError(err)
	}
	if _, sent := session["model"]; sent {
		return newLiveRequestError(errors.New("session.model cannot change after the start"))
	}
	delegation, err := liveChild(session, "delegation")
	if err != nil {
		return newLiveRequestError(err)
	}
	settings, err := liveChild(delegation, "responses")
	if err != nil {
		return newLiveRequestError(err)
	}
	if settings == nil {
		return nil
	}
	if s.delegation == nil {
		return newLiveRequestError(errors.New("this session does not use Responses delegation"))
	}
	if apiErr := s.applyDelegation(settings); apiErr != nil {
		return apiErr
	}
	if err = setLiveValue(delegation, "responses", settings); err == nil {
		err = setLiveValue(session, "delegation", delegation)
	}
	if err == nil {
		err = setLiveValue(event, "session", session)
	}
	return newLiveRequestError(err)
}

// handleTarget forwards one upstream event and reports whether it was the last.
func (s *liveSession) handleTarget(frame liveFrame) bool {
	var event struct {
		Type         string            `json:"type"`
		DelegationID string            `json:"delegation_id"`
		Event        common.RawMessage `json:"event"`
		Usage        struct {
			Seconds float64 `json:"seconds"`
		} `json:"usage"`
	}
	if err := common.Unmarshal(frame.body, &event); err != nil {
		logger.LogWarn(s.c, common.LogText("invalid upstream live event: %s", err.Error()))
	}
	switch event.Type {
	case "session.started":
		s.startedAt = time.Now()
		s.info.SetFirstResponseTime()
	case "session.usage.updated", "session.closed":
		// Usage is cumulative, so an event without it changes nothing.
		if event.Usage.Seconds > 0 {
			s.reportedSeconds = max(s.reportedSeconds, event.Usage.Seconds)
			s.finalUsage = event.Type == "session.closed"
		}
	case "response.event":
		s.observeBackend(event.DelegationID, event.Event)
	}
	if !s.clientGone {
		_ = s.client.SetWriteDeadline(time.Now().Add(liveWriteTimeout))
		if err := s.client.WriteMessage(frame.kind, frame.body); err != nil {
			s.clientGone = true
			s.beginClose(nil)
		}
	}
	s.coverUsage()
	return event.Type == "session.closed"
}

// usedSeconds is the voice time to pay. OpenAI's final count wins; until it
// arrives, or when it never does, the measured time counts as well.
func (s *liveSession) usedSeconds() float64 {
	measured := 0.0
	if !s.startedAt.IsZero() {
		measured = time.Since(s.startedAt).Seconds()
	}
	reported := min(s.reportedSeconds, time.Since(s.info.StartTime).Seconds()+liveUsageLead)
	if s.finalUsage {
		return reported
	}
	return max(reported, measured)
}

func (s *liveSession) coverUsage() {
	if s.closing {
		return
	}
	if apiErr := s.billing.Cover(s.c, s.usedSeconds()); apiErr != nil {
		s.beginClose(apiErr)
	}
}

// beginClose asks upstream to end the session, which returns its final usage.
func (s *liveSession) beginClose(reason *types.NewAPIError) {
	if s.stopErr == nil && reason != nil {
		s.stopErr = reason
		s.sendError("", reason)
	}
	if s.closing {
		return
	}
	s.closing = true
	s.closeTimer.Reset(liveCloseTimeout)
	body, _ := common.Marshal(map[string]string{"type": "session.close", "event_id": "evt_" + common.GetUUID()})
	if err := s.writeTarget(body); err != nil {
		_ = s.target.Close()
	}
}

// observeBackend meters the Responses events nested in response.event.
func (s *liveSession) observeBackend(delegationID string, raw []byte) {
	var event dto.ResponsesStreamResponse
	if len(raw) == 0 {
		return
	}
	if err := common.Unmarshal(raw, &event); err != nil {
		logger.LogWarn(s.c, common.LogText("invalid upstream live event: %s", err.Error()))
		return
	}
	id := s.activeResponse[delegationID]
	if event.Response != nil && event.Response.ID != "" {
		id = event.Response.ID
	}
	if id == "" {
		id = delegationID
	}
	if s.settled[id] {
		return
	}
	response := s.responses[id]
	if response == nil {
		reported := ""
		if event.Response != nil {
			reported = event.Response.Model
		}
		info, apiErr := s.backendInfo(s.requestedBackend(reported), s.delegation)
		if apiErr != nil {
			s.beginClose(apiErr)
			return
		}
		response = &liveBackendResponse{id: id, info: info, accumulator: service.NewResponsesUsageAccumulator(info)}
		s.responses[id] = response
		s.activeResponse[delegationID] = id
		if !info.PriceData.FreeModel {
			// The response is already running upstream. When the balance cannot
			// cover it the session ends, and its real usage is still charged.
			if apiErr = service.PreConsumeBilling(s.c, info.PriceData.QuotaToPreConsume, info); apiErr != nil {
				s.beginClose(apiErr)
			}
		}
	}
	response.info.SetFirstResponseTime()
	response.accumulator.Observe(&event, raw)
	switch event.Type {
	case "response.completed", "response.done", "response.incomplete", "response.failed", "response.cancelled", "response.canceled":
		response.info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonDone, nil)
		s.settleBackend(response)
	}
}

// requestedBackend maps the model a response reports, possibly a dated
// snapshot, to the requested name it is priced by. After session.update a
// response of the previous model can still be running.
func (s *liveSession) requestedBackend(reported string) string {
	best := ""
	for upstream := range s.backendModels {
		if (reported == upstream || strings.HasPrefix(reported, upstream+"-")) && len(upstream) > len(best) {
			best = upstream
		}
	}
	if best == "" {
		return s.backendModel
	}
	return s.backendModels[best]
}

func (s *liveSession) settleBackend(response *liveBackendResponse) {
	delete(s.responses, response.id)
	s.settled[response.id] = true
	ConsumeResponsesQuota(s.c, response.info, response.accumulator.Finish())
}

func (s *liveSession) settle() {
	for _, response := range s.responses {
		response.info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonClientGone, nil)
		s.settleBackend(response)
	}
	if s.startedAt.IsZero() && s.reportedSeconds == 0 {
		// Upstream refused the session; it used no voice time.
		if s.stopErr == nil {
			s.stopErr = types.NewErrorWithStatusCode(errors.New("the upstream live session did not start"), types.ErrorCodeBadResponse, http.StatusBadGateway, types.ErrOptionWithSkipRetry())
		}
		service.RecordRelayErrorLog(s.c, s.info.ChannelId, s.stopErr, s.info)
		RefundFailedRequestBilling(s.c, s.info, s.stopErr)
		return
	}
	s.billing.Settle(s.c, s.usedSeconds())
}

func (s *liveSession) writeTarget(body []byte) error {
	_ = s.target.SetWriteDeadline(time.Now().Add(liveWriteTimeout))
	return s.target.WriteMessage(websocket.TextMessage, body)
}

func (s *liveSession) sendError(clientEventID string, apiErr *types.NewAPIError) {
	if s.clientGone {
		return
	}
	openAIErr := apiErr.ToOpenAIError(common.UpstreamAddresses(s.c)...)
	detail := map[string]any{"type": openAIErr.Type, "code": openAIErr.Code, "message": common.MessageWithRequestId(openAIErr.Message, s.c.GetString(common.RequestIdKey))}
	if clientEventID != "" {
		detail["client_event_id"] = clientEventID
	}
	body, err := common.Marshal(map[string]any{"type": "error", "event_id": helper.GetLocalRealtimeID(s.c), "error": detail})
	if err != nil {
		return
	}
	_ = s.client.SetWriteDeadline(time.Now().Add(liveWriteTimeout))
	_ = s.client.WriteMessage(websocket.TextMessage, body)
}

func (s *liveSession) closeClient(code int) {
	if !s.clientGone {
		_ = s.client.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
	}
}
