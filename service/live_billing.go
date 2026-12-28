package service

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	hosttypes "github.com/QuantumNous/new-api/types"

	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

const (
	// defaultLivePricePerMinute is OpenAI's published USD price of one active
	// GPT-Live voice minute. It applies until an administrator sets a price.
	// https://developers.openai.com/api/docs/models/gpt-live-1.2
	defaultLivePricePerMinute = 0.05
	// liveReserveSeconds of voice time are charged ahead at a time, and
	// liveReserveMargin before they run out the next ones are.
	liveReserveSeconds = 60
	liveReserveMargin  = 10
)

// LiveBilling charges the voice time of one GPT-Live session. Time is reserved
// ahead of its use, so a session never outlives the balance by more than the
// close handshake, and the settlement returns what was not used.
type LiveBilling struct {
	info            *relaycommon.RelayInfo
	pricePerMinute  float64
	reservedSeconds float64
}

// NewLiveBilling prices a session. The fixed price an administrator sets for a
// Live model is its price per voice minute, not per session.
func NewLiveBilling(info *relaycommon.RelayInfo, groupRatio hosttypes.GroupRatioInfo) (*LiveBilling, error) {
	price, configured := ratio_setting.GetModelPrice(info.OriginModelName, false)
	if !configured {
		if !strings.HasPrefix(info.OriginModelName, "gpt-live") {
			return nil, fmt.Errorf("model %s has no fixed price; set its price per voice minute", info.OriginModelName)
		}
		price = defaultLivePricePerMinute
	}
	if price < 0 || math.IsNaN(price) || math.IsInf(price, 0) {
		return nil, fmt.Errorf("model %s has an invalid price", info.OriginModelName)
	}
	info.UsePrice = true
	info.ForcePreConsume = true
	info.PriceData = hosttypes.PriceData{
		ModelPrice:     price,
		UsePrice:       true,
		GroupRatioInfo: groupRatio,
		FreeModel:      price == 0 || groupRatio.GroupRatio == 0,
	}
	return &LiveBilling{info: info, pricePerMinute: price}, nil
}

func (b *LiveBilling) quota(seconds float64) (int, *common.QuotaClamp) {
	return common.QuotaFromDecimalChecked(decimal.NewFromFloat(b.pricePerMinute).
		Mul(decimal.NewFromFloat(common.QuotaPerUnit)).
		Mul(decimal.NewFromFloat(b.info.PriceData.GroupRatioInfo.GroupRatio)).
		Mul(decimal.NewFromFloat(seconds)).
		Div(decimal.NewFromInt(60)))
}

// Cover reserves voice time until usedSeconds plus a margin is paid for. The
// first call opens the billing session. An error means the balance, the token
// or the user can no longer pay for more time.
func (b *LiveBilling) Cover(c *gin.Context, usedSeconds float64) *types.NewAPIError {
	for usedSeconds+liveReserveMargin > b.reservedSeconds {
		if b.reservedSeconds > 0 {
			if apiErr := b.checkPayer(); apiErr != nil {
				return apiErr
			}
		}
		target := b.reservedSeconds + liveReserveSeconds
		if !b.info.PriceData.FreeModel {
			quota, clamp := b.quota(target)
			noteQuotaClamp(b.info, clamp)
			if apiErr := PreConsumeBilling(c, quota, b.info); apiErr != nil {
				return apiErr
			}
		}
		b.reservedSeconds = target
	}
	return nil
}

// checkPayer repeats the checks that let the session start, because a token or
// user disabled during a call must not keep it running.
func (b *LiveBilling) checkPayer() *types.NewAPIError {
	token, err := model.GetTokenByKey(b.info.TokenKey, false)
	if err != nil {
		return types.NewError(err, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
	}
	if token.Status != common.TokenStatusEnabled || token.ExpiredTime != -1 && token.ExpiredTime < common.GetTimestamp() {
		return types.NewError(errors.New("the token is no longer valid"), types.ErrorCodeAccessDenied, types.ErrOptionWithSkipRetry())
	}
	user, err := model.GetUserCache(b.info.UserId)
	if err != nil {
		return types.NewError(err, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
	}
	if user.Status != common.UserStatusEnabled {
		return types.NewError(errors.New("the user is disabled"), types.ErrorCodeAccessDenied, types.ErrOptionWithSkipRetry())
	}
	return nil
}

// Settle charges the seconds the session really used and writes its log.
func (b *LiveBilling) Settle(c *gin.Context, seconds float64) {
	quota, clamp := b.quota(seconds)
	noteQuotaClamp(b.info, clamp)
	model.UpdateUserUsedQuotaAndRequestCount(b.info.UserId, quota)
	model.UpdateChannelUsedQuota(b.info.ChannelId, quota)
	if err := SettleBilling(c, b.info, quota); err != nil {
		logger.LogError(c, common.LogText("error settling billing: %s", err.Error()))
	}
	groupRatio := b.info.PriceData.GroupRatioInfo
	other := GenerateTextOtherInfo(c, b.info, 0, groupRatio.GroupRatio, 0, 0, 0, b.pricePerMinute, groupRatio.GroupSpecialRatio)
	other.SetPublic("live_seconds", seconds)
	attachQuotaSaturation(c, b.info, other)
	model.RecordConsumeLog(c, b.info.UserId, model.RecordConsumeLogParams{
		ChannelId: b.info.ChannelId,
		ModelName: b.info.OriginModelName,
		TokenName: c.GetString("token_name"),
		Quota:     quota,
		Content: []*common.Message{common.NewMessage("Live voice {{seconds}} seconds, price ${{price}} per minute, group ratio {{group_ratio}}", map[string]any{
			"seconds":     fmt.Sprintf("%.0f", seconds),
			"price":       decimal.NewFromFloat(b.pricePerMinute).String(),
			"group_ratio": fmt.Sprintf("%.2f", groupRatio.GroupRatio),
		})},
		TokenId:        b.info.TokenId,
		UseTimeSeconds: int(time.Since(b.info.StartTime).Seconds()),
		IsStream:       true,
		Group:          b.info.UsingGroup,
		Other:          other,
	})
}
