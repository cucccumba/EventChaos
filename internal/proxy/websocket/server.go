package websocket

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	ws "github.com/coder/websocket"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type acceptedDownstream struct {
	conn   *ws.Conn
	reader *transport.Reader

	forwardedHeaders http.Header

	// The cancellation cause is the terminal socket read error.
	finished context.Context
}

func (p *Proxy) handleRequest(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.URL.Path != p.options.Downstream.Path {
		http.NotFound(w, r)
		return
	}

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)

		http.Error(
			w,
			"method not allowed",
			http.StatusMethodNotAllowed,
		)
		return
	}

	offered := offeredSubprotocols(r.Header)

	selected := selectSubprotocol(
		p.options.Downstream.Subprotocols,
		offered,
	)

	if p.options.Downstream.RequireSubprotocol &&
		selected == "" {
		http.Error(
			w,
			"supported websocket subprotocol required",
			http.StatusBadRequest,
		)

		return
	}

	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		http.Error(
			w,
			"websocket proxy is closed",
			http.StatusServiceUnavailable,
		)
		return
	}

	if p.accepting || p.downstream != nil || p.session != nil {
		p.mu.Unlock()

		http.Error(
			w,
			"websocket client already connected",
			http.StatusConflict,
		)
		return
	}

	p.accepting = true
	p.workers.Add(1)

	p.mu.Unlock()

	defer p.workers.Done()

	forwardedHeaders := extractForwardedHeaders(
		r.Header,
		p.options.Upstream.ForwardHeaders,
	)

	var protocols []string

	if selected != "" {
		protocols = []string{selected}
	}

	conn, err := ws.Accept(
		w,
		r,
		&ws.AcceptOptions{
			OriginPatterns: p.options.Downstream.OriginPatterns,
			Subprotocols:   protocols,
		},
	)

	p.mu.Lock()
	p.accepting = false

	if err != nil {
		p.mu.Unlock()
		return
	}

	if p.closed {
		p.mu.Unlock()

		_ = conn.CloseNow()
		return
	}

	conn.SetReadLimit(
		p.options.Downstream.MaxMessageSize,
	)

	finished, finish := context.WithCancelCause(context.Background())
	reader := transport.NewReader(p.options.Downstream.ReadBuffer)
	p.downstream = &acceptedDownstream{
		conn:             conn,
		reader:           reader,
		finished:         finished,
		forwardedHeaders: forwardedHeaders,
	}

	close(p.clientReady)

	p.mu.Unlock()
	finish(reader.Run(conn))
}

func (p *Proxy) serve() {
	defer close(p.serverDone)

	var err error

	if p.scheme == "wss" {
		err = p.server.ServeTLS(p.listener, "", "")
	} else {
		err = p.server.Serve(p.listener)
	}

	if err == nil ||
		errors.Is(err, http.ErrServerClosed) ||
		errors.Is(err, net.ErrClosed) {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.closed {
		p.serverErr = fmt.Errorf(
			"websocket proxy HTTP server: %w",
			err,
		)
	}
}

func (p *Proxy) waitForClient(
	ctx context.Context,
) (*acceptedDownstream, error) {
	ctx, cancel := context.WithTimeout(
		ctx,
		p.options.Downstream.AcceptTimeout,
	)

	defer cancel()

	select {
	case <-ctx.Done():
		return nil, context.Cause(ctx)

	case <-p.serverDone:
		p.mu.Lock()
		defer p.mu.Unlock()

		if p.serverErr != nil {
			return nil, p.serverErr
		}

		return nil, ErrProxyClosed

	case <-p.clientReady:
		p.mu.Lock()
		defer p.mu.Unlock()

		if err := context.Cause(ctx); err != nil {
			return nil, err
		}

		if p.closed || p.downstream == nil {
			return nil, ErrProxyClosed
		}

		return p.downstream, nil
	}
}

func (p *Proxy) serverFailure() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.serverErr != nil {
		return p.serverErr
	}

	return ErrProxyClosed
}

func (p *Proxy) watchServer(
	ctx context.Context,
	cancel context.CancelCauseFunc,
) {
	select {
	case <-p.serverDone:
		cancel(p.serverFailure())

	case <-ctx.Done():
	}
}
