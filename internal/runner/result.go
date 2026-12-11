package runner

import "github.com/cucccumba/eventchaos/internal/engine"

type Result struct {
	ScenarioName string
	Seed         int64
	Stats        engine.Stats
}
