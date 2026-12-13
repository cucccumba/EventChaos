package websocket

import (
	"context"
	"fmt"

	ws "github.com/coder/websocket"
)

func (s *Sink) readLoop(conn *ws.Conn) {
	defer s.workers.Done()
	defer conn.CloseNow()

	for {
		_, _, err := conn.Read(context.Background())

		if err != nil {
			s.setClientError(err)
			return
		}
	}
}

// ClientErrors delivers the first client failure, even if it precedes the receiver.
func (s *Sink) ClientErrors() <-chan error {
	return s.clientErrors
}

func (s *Sink) setClientError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.clientErr != nil {
		return
	}

	s.clientErr = fmt.Errorf(
		"%w: %w",
		ErrClientDisconnected,
		err,
	)
	s.clientErrors <- s.clientErr
}

func (s *Sink) activeConnection() (*ws.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrSinkClosed
	}

	if s.serverErr != nil {
		return nil, s.serverErr
	}

	if s.clientErr != nil {
		return nil, s.clientErr
	}

	if s.conn == nil {
		return nil, ErrClientNotConnected
	}

	return s.conn, nil
}
