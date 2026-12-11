package scenario

import "time"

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

// Sinks

type StdoutSinkConfig struct{}

func (StdoutSinkConfig) sinkConfig() {}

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
	Window int
}

func (ReorderConfig) transformerConfig() {}

type SyncDelayConfig struct {
	Probability float64
	MinDelay    time.Duration
	MaxDelay    time.Duration
}

func (SyncDelayConfig) transformerConfig() {}
