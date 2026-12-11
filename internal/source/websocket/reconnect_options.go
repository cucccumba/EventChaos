package websocket

import (
	"fmt"
	"time"
)

type ReconnectOptions struct {
	Enabled      bool
	InitialDelay time.Duration
	MaxDelay     time.Duration
	MaxAttempts  int
	Jitter       float64
}

func (o ReconnectOptions) Validate() error {
	if !o.Enabled {
		return nil
	}

	if o.InitialDelay <= 0 {
		return fmt.Errorf(
			"reconnect initial delay must be positive",
		)
	}

	if o.MaxDelay < o.InitialDelay {
		return fmt.Errorf(
			"reconnect max delay must be >= initial delay",
		)
	}

	if o.MaxAttempts < 0 {
		return fmt.Errorf(
			"reconnect max attempts must not be negative",
		)
	}

	if !(o.Jitter >= 0 && o.Jitter <= 1) {
		return fmt.Errorf(
			"reconnect jitter must be between 0 and 1",
		)
	}

	return nil
}
