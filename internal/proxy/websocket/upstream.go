package websocket

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func (p *Proxy) connectUpstream(
	ctx context.Context,
	forwardedHeaders http.Header,
	subprotocol string,
) (*ws.Conn, error) {
	dialCtx, cancel := context.WithTimeout(
		ctx,
		p.options.Upstream.ConnectTimeout,
	)
	defer cancel()

	headers := mergeUpstreamHeaders(
		p.options.Upstream.Headers,
		forwardedHeaders,
	)

	var protocols []string

	if subprotocol != "" {
		protocols = []string{subprotocol}
	}

	conn, err := transport.Dial(
		dialCtx,
		p.options.Upstream.URL,
		&ws.DialOptions{
			HTTPClient:   p.client,
			HTTPHeader:   headers,
			Subprotocols: protocols,
		},
	)
	if err != nil {
		if ctxErr := dialCtx.Err(); ctxErr != nil &&
			errors.Is(err, ctxErr) {
			err = context.Cause(dialCtx)
		}

		return nil, fmt.Errorf(
			"connect upstream: %w",
			err,
		)
	}

	if conn.Subprotocol() != subprotocol {
		_ = conn.CloseNow()

		return nil, ErrSubprotocolMismatch
	}

	conn.SetReadLimit(
		p.options.Upstream.MaxMessageSize,
	)

	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		_ = conn.CloseNow()

		return nil, ErrProxyClosed
	}

	if err := context.Cause(ctx); err != nil {
		p.mu.Unlock()

		_ = conn.CloseNow()

		return nil, err
	}

	p.upstream = conn

	p.mu.Unlock()

	return conn, nil
}
