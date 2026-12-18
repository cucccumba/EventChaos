package scenario

import "time"

const CurrentVersion = 1

type Scenario struct {
	Version            int               `yaml:"version"`
	Name               string            `yaml:"name"`
	Description        string            `yaml:"description,omitempty"`
	Seed               *int64            `yaml:"seed,omitempty"`
	MaxInputEvents     uint64            `yaml:"maxinputevents"`
	MaxPublishedEvents uint64            `yaml:"maxpublishedevents"`
	MaxDuration        time.Duration     `yaml:"maxdurationevents"`
	Source             ComponentConfig   `yaml:"source"`
	Transforms         []ComponentConfig `yaml:"transforms"`
	Sink               ComponentConfig   `yaml:"sink"`
	Proxy              *ComponentConfig  `yaml:"proxy,omitempty"`
}

type ComponentConfig struct {
	Type   string         `yaml:"type"`
	Params map[string]any `yaml:",inline"`
}

type ValidatedScenario struct {
	Version            int
	Name               string
	Description        string
	Seed               int64
	MaxInputEvents     uint64
	MaxPublishedEvents uint64
	MaxDuration        time.Duration
	Source             SourceConfig
	Transforms         []TransformerConfig
	Sink               SinkConfig
	Proxy              ProxyConfig
}
