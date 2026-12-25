package scenario

import (
	"github.com/cucccumba/eventchaos/internal/scenario/params"
	"github.com/cucccumba/eventchaos/internal/schedule"
)

func validateSchedule(
	raw map[string]any,
) (*schedule.Config, error) {
	if err := params.ValidateParams(
		raw,
		"start_after_events",
		"start_after",
		"max_events",
		"duration",
	); err != nil {
		return nil, err
	}

	var cfg schedule.Config
	var err error

	cfg.StartAfterEvents, err = params.Uint64Param(
		raw,
		"start_after_events",
		0,
	)
	if err != nil {
		return nil, err
	}

	cfg.StartAfter, err = params.DurationParam(
		raw,
		"start_after",
		0,
	)
	if err != nil {
		return nil, err
	}

	cfg.MaxEvents, err = params.Uint64Param(
		raw,
		"max_events",
		0,
	)
	if err != nil {
		return nil, err
	}

	cfg.Duration, err = params.DurationParam(
		raw,
		"duration",
		0,
	)
	if err != nil {
		return nil, err
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}
