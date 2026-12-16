package websocket

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func newTestProxy(t *testing.T) *Proxy {
	t.Helper()

	upstreamURL, _ := newTestUpstream(t)

	options := validOptions()

	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := proxy.Close(); err != nil {
			t.Error(err)
		}
	})

	return proxy
}

func TestNewProxy(t *testing.T) {
	proxy := newTestProxy(t)

	addr, ok := proxy.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatal("expected TCP address")
	}

	if addr.Port == 0 {
		t.Fatal("expected allocated port")
	}

	expectedURL := "ws://" +
		addr.String() +
		"/events"

	if proxy.URL() != expectedURL {
		t.Fatalf(
			"URL = %q, want %q",
			proxy.URL(),
			expectedURL,
		)
	}
}

func TestNewProxyInvalidOptions(t *testing.T) {
	options := validOptions()
	options.Upstream.URL = ""

	proxy, err := New(
		t.Context(),
		options,
	)

	if err == nil {
		_ = proxy.Close()
		t.Fatal("expected validation error")
	}
}

func TestProxyClose(t *testing.T) {
	proxy := newTestProxy(t)

	address := proxy.Addr().String()

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	conn, err := net.DialTimeout(
		"tcp",
		address,
		time.Second,
	)

	if err == nil {
		_ = conn.Close()
		t.Fatal("listener is still accepting connections")
	}
}

func TestProxyCloseIdempotent(t *testing.T) {
	proxy := newTestProxy(t)

	for i := 0; i < 3; i++ {
		if err := proxy.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProxyMarkStarted(t *testing.T) {
	proxy := newTestProxy(t)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	if err := proxy.markStarted(cancel); err != nil {
		t.Fatal(err)
	}

	err := proxy.markStarted(cancel)

	if !errors.Is(err, ErrProxyAlreadyStarted) {
		t.Fatalf(
			"expected ErrProxyAlreadyStarted, got %v",
			err,
		)
	}
}

func TestProxyStartAfterClose(t *testing.T) {
	proxy := newTestProxy(t)
	_, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	err := proxy.markStarted(cancel)

	if !errors.Is(err, ErrProxyClosed) {
		t.Fatalf(
			"expected ErrProxyClosed, got %v",
			err,
		)
	}
}
