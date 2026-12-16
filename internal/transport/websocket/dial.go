package websocket

import (
	"context"
	"errors"
	"fmt"

	ws "github.com/coder/websocket"
)

// DialError preserves the underlying failure for errors.Is / errors.As
// while keeping possibly credential-bearing URLs out of Error() output.
type DialError struct {
	StatusCode int
	Err        error
}

func (e *DialError) Error() string {
	if e.StatusCode != 0 {
		return fmt.Sprintf("dial websocket: HTTP %d", e.StatusCode)
	}
	return "dial websocket: connection failed"
}

func (e *DialError) Unwrap() error {
	return e.Err
}

// Dial establishes an upstream WebSocket connection without exposing
// URL credentials in formatted errors.
func Dial(ctx context.Context, url string, options *ws.DialOptions) (*ws.Conn, error) {
	conn, response, err := ws.Dial(ctx, url, options)
	if err == nil {
		return conn, nil
	}
	failure := &DialError{Err: err}
	if errors.Is(err, ws.ErrBadStatus) && response != nil {
		failure.StatusCode = response.StatusCode
	}
	return nil, failure
}
