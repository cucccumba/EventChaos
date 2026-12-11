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
}

type ComponentConfig struct {
	Type   string         `yaml:"type"`
	Params map[string]any `yaml:",inline"`
}
