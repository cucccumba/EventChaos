package websocket

import (
	"context"
	"fmt"
	"net/http"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func (p *Proxy) connectUpstream(
	ctx context.Context,
	forwardedHeaders http.Header,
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
	conn, err := transport.Dial(
		dialCtx,
		p.options.Upstream.URL,
		&ws.DialOptions{
			HTTPClient: p.client,
			HTTPHeader: headers,
		},
	)
	if err != nil {
		return nil, fmt.Errorf(
			"connect upstream: %w",
			err,
		)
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

	if err := ctx.Err(); err != nil {
		p.mu.Unlock()

		_ = conn.CloseNow()

		return nil, err
	}

	p.upstream = conn

	p.mu.Unlock()

	return conn, nil
}
