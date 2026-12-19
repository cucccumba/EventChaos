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
	ErrSinkClosed = errors.New(
		"websocket sink is closed",
	)

	ErrClientNotConnected = errors.New(
		"websocket client is not connected",
	)

	ErrClientDisconnected = errors.New(
		"websocket client disconnected",
	)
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
	clientErr error

	clientReady  chan struct{}
	clientErrors chan error
	serverDone   chan struct{}
	done         chan struct{}

	workers sync.WaitGroup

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
		options.TLSConfig = options.TLSConfig.Clone()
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

	if ctx.Err() != nil {
		_ = listener.Close()
		return nil, context.Cause(ctx)
	}

	sink := &Sink{
		options:      options,
		listener:     listener,
		clientReady:  make(chan struct{}),
		clientErrors: make(chan error, 1),
		serverDone:   make(chan struct{}),
		done:         make(chan struct{}),
	}

	sink.server = &http.Server{
		Handler: http.HandlerFunc(
			sink.handleRequest,
		),

		ReadHeaderTimeout: options.ReadHeaderTimeout,
		TLSConfig:         options.TLSConfig,
	}

	go sink.serve()

	return sink, nil
}

func (s *Sink) Addr() net.Addr {
	return s.listener.Addr()
}

func (s *Sink) URL() string {
	scheme := "ws"

	if s.options.TLSConfig != nil {
		scheme = "wss"
	}

	return scheme +
		"://" +
		s.Addr().String() +
		s.options.Path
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

	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	select {
	case <-ctx.Done():
		return context.Cause(ctx)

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
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		_, err := s.activeConnection()

		return err
	}
}

func (s *Sink) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()

		s.closed = true
		conn := s.conn
		clientErr := s.clientErr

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
			if clientErr == nil {
				connErr = conn.Close(
					ws.StatusNormalClosure,
					"",
				)
			} else {
				connErr = conn.CloseNow()
			}

			if errors.Is(connErr, net.ErrClosed) {
				connErr = nil
			}

			_ = conn.CloseNow()
		}

		<-s.serverDone

		s.workers.Wait()

		s.closeErr = errors.Join(
			listenerErr,
			serverErr,
			connErr,
		)
	})

	return s.closeErr
}
