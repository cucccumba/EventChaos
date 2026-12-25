package scenario

import (
	"time"

	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	ws "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	"github.com/cucccumba/eventchaos/internal/schedule"
)

type SourceConfig interface {
	sourceConfig()
}

type SinkConfig interface {
	sinkConfig()
}

type TransformerConfig interface {
	transformerConfig()
}

// Sources

type JSONLSourceConfig struct {
	Path         string
	MaxEventSize int
}

func (JSONLSourceConfig) sourceConfig() {}

type WebSocketSourceConfig struct {
	ws.SourceConfig
}

func (WebSocketSourceConfig) sourceConfig() {}

// Sinks

type StdoutSinkConfig struct{}

func (StdoutSinkConfig) sinkConfig() {}

type WebSocketSinkConfig struct {
	ws.SinkConfig
}

func (WebSocketSinkConfig) sinkConfig() {}

// Transformers

type DuplicateConfig struct {
	Probability float64
}

func (DuplicateConfig) transformerConfig() {}

type DropConfig struct {
	Probability float64
}

func (DropConfig) transformerConfig() {}

type ReorderConfig struct {
	Window       int
	FlushTimeout time.Duration
}

func (ReorderConfig) transformerConfig() {}

type SyncDelayConfig struct {
	Probability float64
	MinDelay    time.Duration
	MaxDelay    time.Duration
}

func (SyncDelayConfig) transformerConfig() {}

type ProxyConfig interface {
	proxyConfig()
}

type ProxyDirectionConfig struct {
	Transforms []TransformerStepConfig
}

type WebSocketProxyConfig struct {
	ws.ProxyConfig

	DownstreamToUpstream ProxyDirectionConfig
	UpstreamToDownstream ProxyDirectionConfig
}

func (WebSocketProxyConfig) proxyConfig() {}

type TransformerStepConfig struct {
	Transformer TransformerConfig
	Matcher     matchconfig.EventMatcherConfig
	Schedule    *schedule.Config
}
