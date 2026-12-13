package websocket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Source struct {
	options Options
	client  *http.Client

	conn    *ws.Conn
	pending []event.Event
	reader  *connectionReader
	workers sync.WaitGroup

	lifecycleCtx context.Context
	cancel       context.CancelFunc

	mu     sync.Mutex
	closed bool
}

func New(
	ctx context.Context,
	options Options,
) (*Source, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}

	options.Headers = options.Headers.Clone()
	if options.ReadBuffer == (transport.ReadBufferLimits{}) {
		options.ReadBuffer = transport.ReadBufferLimits{
			MaxEvents: transport.DefaultReadBufferEvents,
			MaxBytes:  transport.DefaultReadBufferBytes,
		}
	}

	lifecycleCtx, cancel := context.WithCancel(
		context.Background(),
	)

	source := &Source{
		options: options,
		client: transport.NewHTTPClient(
			options.TLSConfig,
		),
		lifecycleCtx: lifecycleCtx,
		cancel:       cancel,
	}

	if err := source.connect(ctx); err != nil {
		cancel()
		source.client.CloseIdleConnections()
		return nil, err
	}

	return source, nil
}

func (s *Source) connect(ctx context.Context) error {
	dialCtx, cancelDial := withOptionalTimeout(
		ctx,
		s.options.ConnectTimeout,
	)

	conn, response, err := ws.Dial(
		dialCtx,
		s.options.URL,
		&ws.DialOptions{
			HTTPHeader: s.options.Headers.Clone(),
			HTTPClient: s.client,
		},
	)

	cancelDial()

	if err != nil {
		failure := &dialError{Err: err}
		if errors.Is(err, ws.ErrBadStatus) &&
			response != nil {
			failure.StatusCode = response.StatusCode
		}
		return failure
	}

	conn.SetReadLimit(s.options.MaxMessageSize)

	initCtx, cancelInit := withOptionalTimeout(
		ctx,
		s.options.InitializationTimeout,
	)

	pending, err := transport.Initialize(
		initCtx,
		conn,
		s.options.Initialization,
	)

	cancelInit()

	if err != nil {
		_ = conn.CloseNow()

		return fmt.Errorf(
			"initialize websocket connection: %w",
			err,
		)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		_ = conn.CloseNow()
		return net.ErrClosed
	}

	if err := ctx.Err(); err != nil {
		_ = conn.CloseNow()
		return err
	}

	s.conn = conn
	s.pending = pending
	reader := &connectionReader{limits: s.options.ReadBuffer, ready: make(chan struct{}, 1)}
	s.reader = reader
	s.workers.Add(1)
	go func() {
		defer s.workers.Done()
		reader.run(conn)
	}()

	return nil
}

func withOptionalTimeout(
	ctx context.Context,
	timeout time.Duration,
) (context.Context, context.CancelFunc) {
	if timeout == 0 {
		return context.WithCancel(ctx)
	}

	return context.WithTimeout(ctx, timeout)
}

func (s *Source) Next(
	ctx context.Context,
) (event.Event, error) {
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stop := context.AfterFunc(
		s.lifecycleCtx,
		cancel,
	)
	defer stop()

	for {
		if err := readCtx.Err(); err != nil {
			return event.Event{}, err
		}

		if s.lifecycleCtx.Err() != nil {
			return event.Event{}, net.ErrClosed
		}

		ev, err := s.read(readCtx)

		if err == nil {
			return ev, nil
		}

		if readCtx.Err() != nil {
			return event.Event{}, readCtx.Err()
		}

		s.disconnect()

		if ws.CloseStatus(err) ==
			ws.StatusNormalClosure {
			return event.Event{}, io.EOF
		}

		if err := s.reconnect(
			readCtx,
			err,
		); err != nil {
			return event.Event{}, fmt.Errorf(
				"read websocket message: %w",
				err,
			)
		}
	}
}

func (s *Source) read(
	ctx context.Context,
) (event.Event, error) {
	if len(s.pending) > 0 {
		ev := s.pending[0]
		s.pending[0] = event.Event{}
		s.pending = s.pending[1:]

		if len(s.pending) == 0 {
			s.pending = nil
		}

		return ev, nil
	}

	return s.reader.next(ctx)
}

func (s *Source) disconnect() {
	s.mu.Lock()

	conn := s.conn
	s.conn = nil

	s.mu.Unlock()

	if conn != nil {
		_ = conn.CloseNow()
	}
}

func (s *Source) Close() error {
	s.mu.Lock()

	if s.closed {
		s.mu.Unlock()
		return nil
	}

	s.closed = true

	conn := s.conn
	s.conn = nil

	s.mu.Unlock()

	s.cancel()
	defer s.client.CloseIdleConnections()
	defer s.workers.Wait()

	if conn == nil {
		return nil
	}

	err := conn.Close(
		ws.StatusNormalClosure,
		"",
	)

	if errors.Is(err, net.ErrClosed) {
		return nil
	}

	return err
}
