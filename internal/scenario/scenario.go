package scenario

import (
	"fmt"
	"time"

	"go.yaml.in/yaml/v3"
)

const CurrentVersion = 1

type Scenario struct {
	Version     int               `yaml:"version"`
	Name        string            `yaml:"name"`
	Description string            `yaml:"description,omitempty"`
	Seed        *int64            `yaml:"seed,omitempty"`
	Limits      LimitConfig       `yaml:"limits,omitempty"`
	Source      ComponentConfig   `yaml:"source"`
	Transforms  []ComponentConfig `yaml:"transforms"`
	Sink        ComponentConfig   `yaml:"sink"`
	Proxy       *ComponentConfig  `yaml:"proxy,omitempty"`
}

type ComponentConfig struct {
	Type   string         `yaml:"type"`
	Params map[string]any `yaml:",inline"`
}

type LimitConfig struct {
	MaxInputEvents     *EventCount    `yaml:"max_input_events,omitempty"`
	MaxPublishedEvents *EventCount    `yaml:"max_published_events,omitempty"`
	MaxDuration        *time.Duration `yaml:"max_duration,omitempty"`
}

type EventCount uint64

func (count *EventCount) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!int" {
		return fmt.Errorf("line %d: event count must be an unsigned integer", node.Line)
	}
	return node.Decode((*uint64)(count))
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
	Transforms         []TransformerStepConfig
	Sink               SinkConfig
	Proxy              ProxyConfig
}
