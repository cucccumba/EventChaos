package runner

import (
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy"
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

	TotalDuration          time.Duration
	InitializationDuration time.Duration
	Stats                  engine.Stats

	ProxyStats *proxy.Stats
}
