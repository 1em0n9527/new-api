package controller

import (
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/relay"

	"github.com/gin-gonic/gin"
)

// LiveWebSocket serves OpenAI's GPT-Live primary WebSocket.
func LiveWebSocket(c *gin.Context) {
	ws, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	if apiErr := relay.LiveWebSocketHelper(c, ws); apiErr != nil {
		logger.LogError(c, common.LogText("live websocket relay error: %s", common.LocalLogPreview(apiErr.Error())))
	}
}
