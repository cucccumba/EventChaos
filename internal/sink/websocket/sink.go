package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"

	ws "github.com/coder/websocket"
)

var (
	ErrSinkClosed = errors.New("websocket sink is closed")
)

type Sink struct {
	options Options

	listener net.Listener
	server   *http.Server

	mu        sync.Mutex
	conn      *ws.Conn
	accepting bool
	closed    bool
	serverErr error

	clientReady chan struct{}
	serverDone  chan struct{}
	done        chan struct{}

	closeOnce sync.Once
	closeErr  error
}

func New(
	ctx context.Context,
	options Options,
) (*Sink, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}

	if options.TLSConfig != nil {
		return nil, fmt.Errorf(
			"server TLS is not supported yet",
		)
	}

	options.OriginPatterns = append(
		[]string(nil),
		options.OriginPatterns...,
	)

	var lc net.ListenConfig

	listener, err := lc.Listen(
		ctx,
		"tcp",
		options.ListenAddress,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"listen websocket sink: %w",
			err,
		)
	}

	if err := ctx.Err(); err != nil {
		_ = listener.Close()
		return nil, err
	}

	sink := &Sink{
		options:     options,
		listener:    listener,
		clientReady: make(chan struct{}),
		serverDone:  make(chan struct{}),
		done:        make(chan struct{}),
	}

	sink.server = &http.Server{
		Handler:           http.HandlerFunc(sink.handleRequest),
		ReadHeaderTimeout: options.ReadHeaderTimeout,
	}

	go sink.serve()

	return sink, nil
}

func (s *Sink) Addr() net.Addr {
	return s.listener.Addr()
}

func (s *Sink) WaitForClient(
	ctx context.Context,
) error {
	if s.options.AcceptTimeout > 0 {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(
			ctx,
			s.options.AcceptTimeout,
		)

		defer cancel()
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-s.done:
		return ErrSinkClosed

	case <-s.serverDone:
		s.mu.Lock()
		defer s.mu.Unlock()

		if s.serverErr != nil {
			return s.serverErr
		}

		return ErrSinkClosed

	case <-s.clientReady:
		s.mu.Lock()
		defer s.mu.Unlock()

		if s.closed {
			return ErrSinkClosed
		}

		if s.serverErr != nil {
			return s.serverErr
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		return nil
	}
}

func (s *Sink) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()

		s.closed = true
		conn := s.conn
		s.conn = nil

		close(s.done)

		s.mu.Unlock()

		listenerErr := s.listener.Close()

		if errors.Is(listenerErr, net.ErrClosed) {
			listenerErr = nil
		}

		serverErr := s.server.Close()

		if errors.Is(serverErr, http.ErrServerClosed) ||
			errors.Is(serverErr, net.ErrClosed) {
			serverErr = nil
		}

		var connErr error

		if conn != nil {
			connErr = conn.CloseNow()

			if errors.Is(connErr, net.ErrClosed) {
				connErr = nil
			}
		}

		<-s.serverDone

		s.closeErr = errors.Join(
			listenerErr,
			serverErr,
			connErr,
		)
	})

	return s.closeErr
}
