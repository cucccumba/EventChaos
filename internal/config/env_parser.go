package config

import "github.com/cucccumba/eventchaos/internal/env"

func loadDotEnv(path string) error {
	return env.LoadDotEnv(path)
}
