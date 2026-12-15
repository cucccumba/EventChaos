package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var (
	ErrProxyClosed = errors.New(
		"websocket proxy is closed",
	)

	ErrProxyAlreadyStarted = errors.New(
		"websocket proxy has already been started",
	)
)

type Proxy struct {
	options Options

	listener net.Listener
	server   *http.Server
	client   *http.Client

	lifecycleCtx context.Context
	cancel       context.CancelFunc

	mu         sync.Mutex
	started    bool
	closed     bool
	accepting  bool
	upstream   *ws.Conn
	downstream *ws.Conn

	downstreamToUpstreamPipeline *engine.Pipeline
	upstreamToDownstreamPipeline *engine.Pipeline

	session *session

	clientReady chan struct{}
	serverDone  chan struct{}
	serverErr   error

	workers sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

func (p *Proxy) Addr() net.Addr {
	return p.listener.Addr()
}

func (p *Proxy) URL() string {
	return "ws://" +
		p.Addr().String() +
		p.options.Downstream.Path
}

func New(
	ctx context.Context,
	options Options,
) (*Proxy, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}

	downstreamToUpstreamSeed := deriveDirectionalSeed(
		options.Seed,
		DownstreamToUpstream,
	)

	upstreamToDownstreamSeed := deriveDirectionalSeed(
		options.Seed,
		UpstreamToDownstream,
	)

	downstreamToUpstreamPipeline, err := buildPipeline(
		DownstreamToUpstream,
		options.DownstreamToUpstream,
		downstreamToUpstreamSeed,
	)
	if err != nil {
		return nil, err
	}

	upstreamToDownstreamPipeline, err := buildPipeline(
		UpstreamToDownstream,
		options.UpstreamToDownstream,
		upstreamToDownstreamSeed,
	)
	if err != nil {
		return nil, err
	}

	var lc net.ListenConfig

	listener, err := lc.Listen(
		ctx,
		"tcp",
		options.Downstream.ListenAddress,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"listen websocket proxy: %w",
			err,
		)
	}

	if err := ctx.Err(); err != nil {
		_ = listener.Close()
		return nil, err
	}

	lifecycleCtx, cancel := context.WithCancel(
		context.Background(),
	)

	proxy := &Proxy{
		options:  options,
		listener: listener,
		client:   transport.NewHTTPClient(nil),

		downstreamToUpstreamPipeline: downstreamToUpstreamPipeline,
		upstreamToDownstreamPipeline: upstreamToDownstreamPipeline,

		lifecycleCtx: lifecycleCtx,
		cancel:       cancel,

		clientReady: make(chan struct{}),
		serverDone:  make(chan struct{}),
	}

	proxy.server = &http.Server{
		Handler: http.HandlerFunc(
			proxy.handleRequest,
		),

		ReadHeaderTimeout: options.Downstream.
			ReadHeaderTimeout,
	}

	return proxy, nil
}

func (p *Proxy) markStarted() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrProxyClosed
	}

	if p.started {
		return ErrProxyAlreadyStarted
	}

	p.started = true

	return nil
}

func (p *Proxy) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()

		p.closed = true

		downstream := p.downstream
		upstream := p.upstream
		activeSession := p.session

		p.downstream = nil
		p.upstream = nil

		p.mu.Unlock()

		p.cancel()

		listenerErr := p.listener.Close()

		if errors.Is(listenerErr, net.ErrClosed) {
			listenerErr = nil
		}

		serverErr := p.server.Close()

		if errors.Is(serverErr, http.ErrServerClosed) ||
			errors.Is(serverErr, net.ErrClosed) {
			serverErr = nil
		}

		var sessionErr error

		if activeSession != nil {
			sessionErr = activeSession.Close()
		}

		downstreamErr := closeConnection(downstream)
		upstreamErr := closeConnection(upstream)

		p.workers.Wait()

		p.client.CloseIdleConnections()

		p.closeErr = errors.Join(
			listenerErr,
			serverErr,
			sessionErr,
			downstreamErr,
			upstreamErr,
		)
	})

	return p.closeErr
}

func closeConnection(conn *ws.Conn) error {
	if conn == nil {
		return nil
	}

	err := conn.CloseNow()

	if errors.Is(err, net.ErrClosed) {
		return nil
	}

	return err
}
