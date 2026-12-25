package schedule

import (
	"errors"
	"time"
)

type Config struct {
	StartAfterEvents uint64
	StartAfter       time.Duration
	MaxEvents        uint64
	Duration         time.Duration
}

func (c Config) Validate() error {
	if c.StartAfter < 0 {
		return errors.New("start_after must not be negative")
	}

	if c.Duration < 0 {
		return errors.New("duration must not be negative")
	}

	if c.StartAfter > 0 && c.StartAfterEvents > 0 {
		return errors.New(
			"start_after and start_after_events are mutually exclusive",
		)
	}

	return nil
}
