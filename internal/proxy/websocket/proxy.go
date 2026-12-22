package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"sync"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

var (
	ErrProxyClosed = session.ErrProxyClosed

	ErrProxyAlreadyStarted = errors.New(
		"websocket proxy has already been started",
	)
)

type Proxy struct {
	options Options
	scheme  string

	listener net.Listener
	server   *http.Server
	client   *http.Client

	mu         sync.Mutex
	started    bool
	closed     bool
	accepting  bool
	upstream   *ws.Conn
	downstream *acceptedDownstream
	runCancel  context.CancelCauseFunc

	downstreamToUpstreamPipeline *engine.Pipeline
	upstreamToDownstreamPipeline *engine.Pipeline

	session *session.Session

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
	return p.scheme + "://" +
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

	if options.Downstream.MaxHeaderBytes == 0 {
		options.Downstream.MaxHeaderBytes =
			transport.DefaultProxyMaxHeaderBytes
	}

	if options.Downstream.HandshakeWriteTimeout == 0 {
		options.Downstream.HandshakeWriteTimeout =
			transport.DefaultProxyHandshakeWriteTimeout
	}

	options.Upstream.Headers = cloneHeaders(
		options.Upstream.Headers,
	)

	options.Upstream.ForwardHeaders = cloneForwardHeaders(
		options.Upstream.ForwardHeaders,
	)

	downstreamToUpstreamSeed := deriveDirectionalSeed(
		options.Seed,
		DownstreamToUpstream,
	)

	upstreamToDownstreamSeed := deriveDirectionalSeed(
		options.Seed,
		UpstreamToDownstream,
	)

	options.Downstream.OriginPatterns = slices.Clone(
		options.Downstream.OriginPatterns,
	)

	options.Downstream.Subprotocols = slices.Clone(
		options.Downstream.Subprotocols,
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

	// Transformer factories are only needed during
	// pipeline construction.
	options.DownstreamToUpstream.TransformerFactory = nil
	options.UpstreamToDownstream.TransformerFactory = nil

	var lc net.ListenConfig

	listener, err := lc.Listen(
		ctx,
		"tcp",
		options.Downstream.ListenAddress,
	)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, context.Cause(ctx)
		}
		return nil, fmt.Errorf(
			"listen websocket proxy: %w",
			err,
		)
	}

	if err := ctx.Err(); err != nil {
		_ = listener.Close()
		return nil, context.Cause(ctx)
	}

	client := transport.NewHTTPClient(
		prepareUpstreamTLS(options.Upstream.TLSConfig),
	)

	client.CheckRedirect = func(
		req *http.Request,
		via []*http.Request,
	) error {
		return http.ErrUseLastResponse
	}

	options.Upstream.TLSConfig = nil

	serverTLS := prepareDownstreamTLS(
		options.Downstream.TLSConfig,
	)

	scheme := "ws"

	if serverTLS != nil {
		scheme = "wss"
	}

	options.Downstream.TLSConfig = nil

	proxy := &Proxy{
		options:  options,
		scheme:   scheme,
		listener: listener,
		client:   client,

		downstreamToUpstreamPipeline: downstreamToUpstreamPipeline,
		upstreamToDownstreamPipeline: upstreamToDownstreamPipeline,

		clientReady: make(chan struct{}),
		serverDone:  make(chan struct{}),
	}

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)

	proxy.server = &http.Server{
		Handler: http.HandlerFunc(
			proxy.handleRequest,
		),

		ReadHeaderTimeout: options.Downstream.
			ReadHeaderTimeout,

		WriteTimeout: options.Downstream.
			HandshakeWriteTimeout,

		MaxHeaderBytes: options.Downstream.
			MaxHeaderBytes,

		TLSConfig: serverTLS,

		Protocols: protocols,

		ErrorLog: options.Logger,
	}

	return proxy, nil
}

func (p *Proxy) markStarted(
	cancel context.CancelCauseFunc,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return ErrProxyClosed
	}

	if p.started {
		return ErrProxyAlreadyStarted
	}

	p.started = true
	p.runCancel = cancel

	return nil
}

func (p *Proxy) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()

		p.closed = true

		if p.runCancel != nil {
			p.runCancel(ErrProxyClosed)

			p.runCancel = nil
		}

		downstream := p.downstream
		upstream := p.upstream
		activeSession := p.session

		p.downstream = nil
		p.upstream = nil

		p.downstreamToUpstreamPipeline = nil
		p.upstreamToDownstreamPipeline = nil

		p.mu.Unlock()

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
			sessionErr = activeSession.Wait()
		}

		var downstreamErr error
		if downstream != nil {
			downstreamErr = session.CloseConnection(downstream.conn)
		}
		upstreamErr := session.CloseConnection(upstream)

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
