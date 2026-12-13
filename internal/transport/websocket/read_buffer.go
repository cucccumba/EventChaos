package websocket

import "errors"

const (
	DefaultReadBufferEvents = 16
	DefaultReadBufferBytes  = 16 << 20
)

type ReadBufferLimits struct {
	MaxEvents int
	MaxBytes  int64
}

func (l ReadBufferLimits) Validate() error {
	if l.MaxEvents <= 0 {
		return errors.New("max_events must be positive")
	}
	if l.MaxBytes <= 0 {
		return errors.New("max_bytes must be positive")
	}
	return nil
}
