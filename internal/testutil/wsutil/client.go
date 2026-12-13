package wsutil

import (
	"context"
	"errors"
	"net"
	"time"

	ws "github.com/coder/websocket"
)

func DialWhenReady(
	ctx context.Context,
	url string,
	options *ws.DialOptions,
) (*ws.Conn, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		conn, _, err := ws.Dial(ctx, url, options)
		if err == nil {
			return conn, nil
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		var opErr *net.OpError

		if !errors.As(err, &opErr) ||
			opErr.Op != "dial" {
			return nil, err
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()

		case <-ticker.C:
		}
	}
}

func FreeAddress() (string, error) {
	listener, err := net.Listen(
		"tcp",
		"127.0.0.1:0",
	)
	if err != nil {
		return "", err
	}

	address := listener.Addr().String()

	if err := listener.Close(); err != nil {
		return "", err
	}

	return address, nil
}
