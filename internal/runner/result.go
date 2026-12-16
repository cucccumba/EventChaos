package runner

import (
	"github.com/cucccumba/eventchaos/internal/engine"
	wsproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
)

type ExecutionMode string

const (
	ModeStreaming ExecutionMode = "streaming"
	ModeProxy     ExecutionMode = "proxy"
)

type Result struct {
	Mode ExecutionMode

	ScenarioName string
	Seed         int64

	Stats engine.Stats

	ProxyStats *wsproxy.ProxyStats
}
