package websocket

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestProxyAcceptsDownstream(t *testing.T) {
	proxy := newTestProxy(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx, 0, 0)

		done <- err
	}()

	conn, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	select {
	case <-proxy.clientReady:
	case <-ctx.Done():
		t.Fatal("downstream client was not accepted")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected run error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyRejectsSecondClient(t *testing.T) {
	proxy := newTestProxy(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx, 0, 0)

		done <- err
	}()

	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("proxy did not stop")
		}
	}()

	first, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer first.CloseNow()

	second, response, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)

	if err == nil {
		_ = second.CloseNow()
		t.Fatal("second client was accepted")
	}

	if response == nil {
		t.Fatal("expected HTTP response")
	}

	if response.StatusCode != http.StatusConflict {
		t.Fatalf(
			"status = %d, want %d",
			response.StatusCode,
			http.StatusConflict,
		)
	}
}

func TestProxyAcceptTimeout(t *testing.T) {
	options := validOptions()

	options.Downstream.ListenAddress = "127.0.0.1:0"
	options.Downstream.AcceptTimeout =
		50 * time.Millisecond

	proxy, err := New(
		t.Context(),
		options,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	_, err = proxy.Run(ctx, 0, 0)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf(
			"expected deadline exceeded, got %v",
			err,
		)
	}

	if ctx.Err() != nil {
		t.Fatal("parent context expired before accept timeout")
	}
}
