package scenario

const CurrentVersion = 1

type Scenario struct {
	Version     int               `yaml:"version"`
	Name        string            `yaml:"name"`
	Description string            `yaml:"description,omitempty"`
	Seed        *int64            `yaml:"seed,omitempty"`
	Source      ComponentConfig   `yaml:"source"`
	Transforms  []ComponentConfig `yaml:"transforms"`
	Sink        ComponentConfig   `yaml:"sink"`
	Proxy       *ComponentConfig  `yaml:"proxy,omitempty"`
}

type ComponentConfig struct {
	Type   string         `yaml:"type"`
	Params map[string]any `yaml:",inline"`
}

type ValidatedScenario struct {
	Version     int
	Name        string
	Description string
	Seed        int64
	Source      SourceConfig
	Transforms  []TransformerConfig
	Sink        SinkConfig
	Proxy       ProxyConfig
}
