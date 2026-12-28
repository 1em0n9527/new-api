package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/wsmanager"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const liveTestStart = `{"type":"session.start","event_id":"start-1","session":{"model":"gpt-live-1.2","delegation":{"type":"responses","responses":{"model":"live-backend","tools":[{"type":"web_search"}]}}}}`

type liveTest struct {
	user        *model.User
	token       *model.Token
	channel     *model.Channel
	url         string
	connections atomic.Int32
	// refusals is how many upstream handshakes fail before one succeeds.
	refusals atomic.Int32
	done     chan struct{}
}

// newLiveTest runs the gateway against a scripted upstream. One voice minute
// costs 25000 quota, and the backend 1 quota per prompt token and 2 per
// completion token.
func newLiveTest(t *testing.T, userQuota, tokenQuota int, upstream func(*testing.T, *websocket.Conn, *http.Request)) *liveTest {
	t.Helper()
	require.NoError(t, i18n.Init())
	user, token := setupResponsesWSRequestTest(t)
	previousBatch, previousLogs, previousCount, previousQuota := common.BatchUpdateEnabled, common.LogConsumeEnabled, constant.CountToken, common.QuotaPerUnit
	common.BatchUpdateEnabled, common.LogConsumeEnabled, constant.CountToken, common.QuotaPerUnit = false, true, false, 500000
	saved := map[string]string{}
	require.NoError(t, config.GlobalConfig.SaveToDB(func(key, value string) error {
		switch key {
		case "billing_setting.billing_mode", "billing_setting.billing_expr", "group_ratio_setting.group_ratio":
			saved[key] = value
		}
		return nil
	}))
	t.Cleanup(func() {
		common.BatchUpdateEnabled, common.LogConsumeEnabled, constant.CountToken, common.QuotaPerUnit = previousBatch, previousLogs, previousCount, previousQuota
		require.NoError(t, config.GlobalConfig.LoadFromDB(saved))
	})
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{
		"billing_setting.billing_mode":    `{"live-backend":"tiered_expr","live-expensive":"tiered_expr"}`,
		"billing_setting.billing_expr":    `{"live-backend":"tier(\"base\", p * 2 + c * 4)","live-expensive":"tier(\"base\", p * 20 + c * 40)"}`,
		"group_ratio_setting.group_ratio": `{"default":1}`,
	}))
	require.NoError(t, model.DB.AutoMigrate(&model.Channel{}, &model.Ability{}))
	require.NoError(t, model.LOG_DB.AutoMigrate(&model.Log{}))
	require.NoError(t, model.DB.Model(user).Updates(map[string]any{"quota": userQuota, "setting": `{"billing_preference":"wallet_only"}`}).Error)
	require.NoError(t, model.DB.Model(token).Update("remain_quota", tokenQuota).Error)

	fixture := &liveTest{user: user, token: token, done: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fixture.refusals.Add(-1) >= 0 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer ws.Close()
		fixture.connections.Add(1)
		upstream(t, ws, r)
	}))
	t.Cleanup(server.Close)
	mapping := `{"gpt-live-1.2":"live-upstream","live-backend":"backend-upstream"}`
	fixture.channel = &model.Channel{Name: "live-upstream", Key: "upstream-key", Status: common.ChannelStatusEnabled, Type: constant.ChannelTypeOpenAI, Group: "default", Models: "gpt-live-1.2,live-backend", BaseURL: &server.URL, ModelMapping: &mapping}
	require.NoError(t, model.DB.Create(fixture.channel).Error)
	for _, name := range []string{"gpt-live-1.2", "live-backend"} {
		require.NoError(t, model.DB.Create(&model.Ability{ChannelId: fixture.channel.Id, Model: name, Group: "default", Enabled: true}).Error)
	}
	engine := gin.New()
	engine.GET("/v1/live/sessions", middleware.TokenAuth(), middleware.ModelRequestRateLimit(), func(c *gin.Context) {
		defer close(fixture.done)
		c.Set(common.RequestIdKey, "live-request")
		LiveWebSocket(c)
	})
	gateway := httptest.NewServer(engine)
	t.Cleanup(gateway.Close)
	fixture.url = "ws" + strings.TrimPrefix(gateway.URL, "http") + "/v1/live/sessions"
	return fixture
}

func (f *liveTest) dial(t *testing.T, start string) *websocket.Conn {
	t.Helper()
	client, _, err := websocket.DefaultDialer.Dial(f.url, http.Header{"Authorization": []string{"Bearer sk-" + f.token.Key}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(start)))
	return client
}

func (f *liveTest) wait(t *testing.T) {
	t.Helper()
	select {
	case <-f.done:
	case <-time.After(20 * time.Second):
		t.Fatal("the gateway did not end the session")
	}
}

// spent returns the consume logs and checks that the user, the token and the
// channel were charged exactly their sum.
func (f *liveTest) spent(t *testing.T) []model.Log {
	t.Helper()
	var logs []model.Log
	require.NoError(t, model.LOG_DB.Where("type = ? AND token_id = ?", model.LogTypeConsume, f.token.Id).Order("id").Find(&logs).Error)
	total := 0
	for _, log := range logs {
		total += log.Quota
	}
	assert.EventuallyWithT(t, func(t *assert.CollectT) {
		var user model.User
		var token model.Token
		var channel model.Channel
		require.NoError(t, model.DB.First(&user, f.user.Id).Error)
		require.NoError(t, model.DB.First(&token, f.token.Id).Error)
		require.NoError(t, model.DB.First(&channel, f.channel.Id).Error)
		assert.Equal(t, f.user.Quota-total, user.Quota)
		assert.Equal(t, f.token.RemainQuota-total, token.RemainQuota)
		assert.EqualValues(t, total, channel.UsedQuota)
	}, 10*time.Second, 20*time.Millisecond)
	return logs
}

func liveSend(t *testing.T, ws *websocket.Conn, events ...string) {
	t.Helper()
	for _, event := range events {
		assert.NoError(t, ws.WriteMessage(websocket.TextMessage, []byte(event)))
	}
}

// liveUntil reads events until one has the wanted type.
func liveUntil(t *testing.T, ws *websocket.Conn, eventType string) map[string]any {
	t.Helper()
	assert.NoError(t, ws.SetReadDeadline(time.Now().Add(5*time.Second)))
	for {
		_, data, err := ws.ReadMessage()
		if !assert.NoError(t, err, "waiting for %s", eventType) {
			return map[string]any{}
		}
		event := map[string]any{}
		assert.NoError(t, common.Unmarshal(data, &event))
		if event["type"] == eventType {
			return event
		}
	}
}

func TestLiveWebSocketChargesVoiceTimeAndBackend(t *testing.T) {
	fixture := newLiveTest(t, 200000, 100000, func(t *testing.T, ws *websocket.Conn, r *http.Request) {
		assert.Equal(t, "/v1/live/sessions", r.URL.String())
		assert.Equal(t, "Bearer upstream-key", r.Header.Get("Authorization"))
		start := liveUntil(t, ws, "session.start")
		session := start["session"].(map[string]any)
		assert.Equal(t, "live-upstream", session["model"])
		settings := session["delegation"].(map[string]any)["responses"].(map[string]any)
		assert.Equal(t, "backend-upstream", settings["model"])
		assert.Len(t, settings["tools"], 1)
		liveSend(t, ws, `{"type":"session.started","session":{}}`, `{"type":"session.usage.updated","usage":{"seconds":30}}`)
		assert.Equal(t, "AAAA", liveUntil(t, ws, "session.input_audio.append")["audio"])
		completed := `{"type":"response.event","delegation_id":"d1","event":{"type":"response.completed","response":{"id":"r1","model":"backend-upstream-2026-11-01","usage":{"input_tokens":3000,"output_tokens":500,"total_tokens":3500}}}}`
		liveSend(t, ws,
			`{"type":"response.event","delegation_id":"d1","event":{"type":"response.created","response":{"id":"r1","model":"backend-upstream-2026-11-01"}}}`,
			`{"type":"response.event","delegation_id":"d1","event":{"type":"response.output_text.delta","delta":"hi"}}`,
			completed, completed,
			`{"type":"session.output_audio.delta","delta":"BBBB"}`)
		liveUntil(t, ws, "session.close")
		liveSend(t, ws, `{"type":"session.closed","reason":"close_requested","usage":{"seconds":42}}`)
	})
	client := fixture.dial(t, liveTestStart)
	liveUntil(t, client, "session.started")
	liveSend(t, client, `{"type":"session.input_audio.append","audio":"AAAA"}`)
	assert.Equal(t, "BBBB", liveUntil(t, client, "session.output_audio.delta")["delta"])
	liveSend(t, client, `{"type":"session.close"}`)
	liveUntil(t, client, "session.closed")
	fixture.wait(t)

	fixture.user.Quota, fixture.token.RemainQuota = 200000, 100000
	logs := fixture.spent(t)
	require.Len(t, logs, 2)
	assert.Equal(t, "live-backend", logs[0].ModelName)
	assert.Equal(t, 4000, logs[0].Quota)
	assert.Equal(t, 3000, logs[0].PromptTokens)
	assert.Equal(t, "gpt-live-1.2", logs[1].ModelName)
	assert.Equal(t, 17500, logs[1].Quota)
	assert.Contains(t, logs[1].Other, `"live_seconds":42`)
}

func TestLiveWebSocketRetriesTheHandshake(t *testing.T) {
	previousRetries := common.RetryTimes
	common.RetryTimes = 1
	t.Cleanup(func() { common.RetryTimes = previousRetries })
	for _, tc := range []struct {
		name     string
		refusals int32
		charges  int
	}{{"second attempt succeeds", 1, 1}, {"every attempt fails", 9, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLiveTest(t, 100000, 100000, func(t *testing.T, ws *websocket.Conn, _ *http.Request) {
				session := liveUntil(t, ws, "session.start")["session"].(map[string]any)
				assert.Equal(t, "live-upstream", session["model"])
				assert.Equal(t, "backend-upstream", session["delegation"].(map[string]any)["responses"].(map[string]any)["model"])
				liveSend(t, ws, `{"type":"session.started"}`, `{"type":"session.closed","usage":{"seconds":6}}`)
			})
			fixture.refusals.Store(tc.refusals)
			client := fixture.dial(t, liveTestStart)
			if tc.charges > 0 {
				liveUntil(t, client, "session.closed")
			} else {
				liveUntil(t, client, "error")
			}
			fixture.wait(t)
			fixture.user.Quota, fixture.token.RemainQuota = 100000, 100000
			assert.Len(t, fixture.spent(t), tc.charges)
		})
	}
}

func TestLiveWebSocketEndings(t *testing.T) {
	started := []string{`{"type":"session.started","session":{}}`}
	closeWith := func(seconds string) func(*testing.T, *websocket.Conn) {
		return func(t *testing.T, ws *websocket.Conn) {
			liveUntil(t, ws, "session.close")
			liveSend(t, ws, `{"type":"session.closed","reason":"close_requested","usage":{"seconds":`+seconds+`}}`)
		}
	}
	for _, tc := range []struct {
		name        string
		quota       int
		tokenQuota  int
		events      []string
		finish      func(*testing.T, *websocket.Conn)
		act         func(*testing.T, *liveTest, *websocket.Conn)
		wantError   bool
		wantCharges []int
	}{
		{name: "user balance runs out", quota: 30000, tokenQuota: 100000, events: append(started, `{"type":"session.usage.updated","usage":{"seconds":55}}`), finish: closeWith("56"), wantError: true, wantCharges: []int{23333}},
		{name: "token quota runs out", quota: 100000, tokenQuota: 30000, events: append(started, `{"type":"session.usage.updated","usage":{"seconds":55}}`), finish: closeWith("56"), wantError: true, wantCharges: []int{23333}},
		{name: "more minutes are paid", quota: 100000, tokenQuota: 100000, events: append(started, `{"type":"session.usage.updated","usage":{"seconds":55}}`), finish: closeWith("58"), act: func(t *testing.T, _ *liveTest, client *websocket.Conn) {
			liveUntil(t, client, "session.usage.updated")
			liveSend(t, client, `{"type":"session.close"}`)
		}, wantCharges: []int{24167}},
		{name: "client disconnects", quota: 100000, tokenQuota: 100000, events: started, finish: closeWith("12"), act: func(t *testing.T, _ *liveTest, client *websocket.Conn) {
			liveUntil(t, client, "session.started")
			_ = client.Close()
		}, wantCharges: []int{5000}},
		{name: "upstream disconnects", quota: 100000, tokenQuota: 100000, events: append(started, `{"type":"session.usage.updated","usage":{"seconds":30}}`), finish: func(*testing.T, *websocket.Conn) {}, wantCharges: []int{12500}},
		{name: "upstream refuses the session", quota: 100000, tokenQuota: 100000, events: []string{`{"type":"error","error":{"type":"invalid_request_error","code":"bad_voice","message":"no"}}`}, finish: func(*testing.T, *websocket.Conn) {}, wantError: true},
		{name: "implausible usage is bounded", quota: 100000, tokenQuota: 100000, events: started, finish: func(t *testing.T, ws *websocket.Conn) {
			liveSend(t, ws, `{"type":"session.closed","usage":{"seconds":1e18}}`)
		}, wantCharges: []int{25000}},
		{name: "channel is disabled", quota: 100000, tokenQuota: 100000, events: started, finish: closeWith("6"), act: func(t *testing.T, f *liveTest, client *websocket.Conn) {
			liveUntil(t, client, "session.started")
			require.Equal(t, 1, wsmanager.CloseChannel(f.channel.Id, "channel disabled"))
		}, wantError: true, wantCharges: []int{2500}},
		{name: "backend overdraws the balance", quota: 26000, tokenQuota: 100000, events: append(started,
			`{"type":"response.event","delegation_id":"d1","event":{"type":"response.created","response":{"id":"r1"}}}`,
			`{"type":"response.event","delegation_id":"d1","event":{"type":"response.completed","response":{"id":"r1","usage":{"input_tokens":3000,"output_tokens":500,"total_tokens":3500}}}}`), finish: closeWith("12"), wantError: true, wantCharges: []int{4000, 5000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLiveTest(t, tc.quota, tc.tokenQuota, func(t *testing.T, ws *websocket.Conn, _ *http.Request) {
				liveUntil(t, ws, "session.start")
				liveSend(t, ws, tc.events...)
				tc.finish(t, ws)
			})
			client := fixture.dial(t, liveTestStart)
			if tc.act != nil {
				tc.act(t, fixture, client)
			}
			if tc.wantError {
				assert.NotEmpty(t, liveUntil(t, client, "error")["error"].(map[string]any)["message"])
			}
			fixture.wait(t)
			fixture.user.Quota, fixture.token.RemainQuota = tc.quota, tc.tokenQuota
			var charges []int
			for _, log := range fixture.spent(t) {
				charges = append(charges, log.Quota)
			}
			// The measured time of an instant test session rounds within a second.
			require.Len(t, charges, len(tc.wantCharges))
			for i, want := range tc.wantCharges {
				assert.InDelta(t, want, charges[i], 420)
			}
		})
	}
}

func TestLiveWebSocketRejectsStart(t *testing.T) {
	for _, tc := range []struct {
		name  string
		quota int
		start string
		setup func(*testing.T, *liveTest)
		want  string
	}{
		{name: "less than a minute of balance", quota: 20000, start: liveTestStart},
		{name: "not session.start", quota: 100000, start: `{"type":"session.close"}`, want: "session.start"},
		{name: "no model", quota: 100000, start: `{"type":"session.start","session":{}}`, want: "session.model"},
		{name: "backend without a model", quota: 100000, start: `{"type":"session.start","session":{"model":"gpt-live-1.2","delegation":{"type":"responses","responses":{"tools":[]}}}}`, want: "delegation.responses.model"},
		{name: "backend hidden behind an unknown mode", quota: 100000, start: strings.Replace(liveTestStart, `"type":"responses",`, "", 1), want: "delegation.type"},
		{name: "backend not on the channel", quota: 100000, start: strings.Replace(liveTestStart, "live-backend", "live-expensive", 1), want: "live-expensive"},
		{name: "duplicate backend keys", quota: 100000, start: strings.Replace(liveTestStart, `"model":"live-backend"`, `"model":"live-backend","model":"live-expensive"`, 1), want: "live-expensive"},
		{name: "backend not allowed for the token", quota: 100000, start: liveTestStart, want: "live-backend", setup: func(t *testing.T, f *liveTest) {
			require.NoError(t, model.DB.Model(f.token).Updates(map[string]any{"model_limits_enabled": true, "model_limits": "gpt-live-1.2"}).Error)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLiveTest(t, tc.quota, 100000, func(*testing.T, *websocket.Conn, *http.Request) {})
			if tc.setup != nil {
				tc.setup(t, fixture)
			}
			client := fixture.dial(t, tc.start)
			assert.Contains(t, liveUntil(t, client, "error")["error"].(map[string]any)["message"], tc.want)
			fixture.wait(t)
			assert.Zero(t, fixture.connections.Load(), "a rejected session must not reach upstream")
			fixture.user.Quota, fixture.token.RemainQuota = tc.quota, 100000
			assert.Empty(t, fixture.spent(t))
		})
	}
}

func TestLiveWebSocketChecksUpdates(t *testing.T) {
	fixture := newLiveTest(t, 100000, 100000, func(t *testing.T, ws *websocket.Conn, _ *http.Request) {
		liveUntil(t, ws, "session.start")
		liveSend(t, ws, `{"type":"session.started"}`)
		// Only the accepted update arrives, with the upstream model name.
		update := liveUntil(t, ws, "session.update")
		assert.Equal(t, "ok", update["event_id"])
		settings := update["session"].(map[string]any)["delegation"].(map[string]any)["responses"].(map[string]any)
		assert.Equal(t, map[string]any{"model": "backend-upstream", "tool_choice": "none"}, settings)
		liveUntil(t, ws, "session.close")
		liveSend(t, ws, `{"type":"session.closed","usage":{"seconds":6}}`)
	})
	client := fixture.dial(t, liveTestStart)
	liveUntil(t, client, "session.started")
	for _, event := range []string{
		`{"type":"session.update","event_id":"bad","session":{"delegation":{"responses":{"model":"live-expensive"}}}}`,
		`{"type":"session.update","event_id":"bad","session":{"model":"gpt-live-9"}}`,
		`{"type":"session.start","event_id":"bad","session":{"model":"gpt-live-1.2"}}`,
	} {
		liveSend(t, client, event)
		assert.Equal(t, "bad", liveUntil(t, client, "error")["error"].(map[string]any)["client_event_id"])
	}
	liveSend(t, client,
		`{"type":"session.update","event_id":"ok","session":{"delegation":{"responses":{"model":"live-backend","tool_choice":"none"}}}}`,
		`{"type":"session.close"}`)
	liveUntil(t, client, "session.closed")
	fixture.wait(t)
	fixture.user.Quota, fixture.token.RemainQuota = 100000, 100000
	logs := fixture.spent(t)
	require.Len(t, logs, 1)
	assert.Equal(t, 2500, logs[0].Quota)
}
