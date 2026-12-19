package websocket

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func assertMessage(
	t *testing.T,
	ctx context.Context,
	conn *ws.Conn,
	expectedType ws.MessageType,
	expectedPayload []byte,
) {
	t.Helper()

	messageType, payload, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if messageType != expectedType {
		t.Fatalf(
			"message type = %v, want %v",
			messageType,
			expectedType,
		)
	}

	if !bytes.Equal(payload, expectedPayload) {
		t.Fatalf(
			"payload = %x, want %x",
			payload,
			expectedPayload,
		)
	}
}

func newActiveProxy(
	t *testing.T,
	ctx context.Context,
) (*Proxy, *ws.Conn, *ws.Conn, <-chan error) {
	return newActiveProxyWithOptions(
		t,
		ctx,
		nil,
	)
}

func newActiveProxyWithOptions(
	t *testing.T,
	ctx context.Context,
	modify func(*Options),
) (*Proxy, *ws.Conn, *ws.Conn, <-chan error) {
	t.Helper()

	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()
	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	if modify != nil {
		modify(&options)
	}

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = proxy.Close()
	})

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx, 0, 0)

		done <- err
	}()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = client.CloseNow()
	})

	var peer *ws.Conn

	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}

	t.Cleanup(func() {
		_ = peer.CloseNow()
	})

	// Ensure the session is active, not merely connected.
	payload := []byte("session-ready")

	if err := client.Write(
		ctx,
		ws.MessageText,
		payload,
	); err != nil {
		t.Fatal(err)
	}

	assertMessage(
		t,
		ctx,
		peer,
		ws.MessageText,
		payload,
	)

	return proxy, client, peer, done
}

func TestProxyBidirectionalForwarding(t *testing.T) {
	upstreamURL, accepted := newTestUpstream(t)

	options := validOptions()
	options.Upstream.URL = upstreamURL
	options.Downstream.ListenAddress = "127.0.0.1:0"

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, err := New(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	done := make(chan error, 1)

	go func() {
		_, err := proxy.Run(ctx, 0, 0)

		done <- err
	}()

	client, _, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	var peer *ws.Conn

	select {
	case peer = <-accepted:
	case <-ctx.Done():
		t.Fatal("upstream was not connected")
	}
	defer peer.CloseNow()

	// Downstream -> Upstream

	request := []byte(`{"action":"subscribe"}`)

	if err := client.Write(
		ctx,
		ws.MessageText,
		request,
	); err != nil {
		t.Fatal(err)
	}

	assertMessage(
		t,
		ctx,
		peer,
		ws.MessageText,
		request,
	)

	// Upstream -> Downstream

	response := []byte(`{"status":"subscribed"}`)

	if err := peer.Write(
		ctx,
		ws.MessageText,
		response,
	); err != nil {
		t.Fatal(err)
	}

	assertMessage(
		t,
		ctx,
		client,
		ws.MessageText,
		response,
	)

	// Binary: Downstream -> Upstream

	binaryRequest := []byte{0x00, 0x01, 0xFF}

	if err := client.Write(
		ctx,
		ws.MessageBinary,
		binaryRequest,
	); err != nil {
		t.Fatal(err)
	}

	assertMessage(
		t,
		ctx,
		peer,
		ws.MessageBinary,
		binaryRequest,
	)

	// Binary: Upstream -> Downstream

	binaryResponse := []byte{0xFF, 0x00, 0xAB}

	if err := peer.Write(
		ctx,
		ws.MessageBinary,
		binaryResponse,
	); err != nil {
		t.Fatal(err)
	}

	assertMessage(
		t,
		ctx,
		client,
		ws.MessageBinary,
		binaryResponse,
	)

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf(
				"unexpected run error: %v",
				err,
			)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxySessionOwnership(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, _, _, done := newActiveProxy(
		t,
		ctx,
	)

	proxy.mu.Lock()

	activeSession := proxy.session
	downstream := proxy.downstream
	upstream := proxy.upstream

	proxy.mu.Unlock()

	if activeSession == nil {
		t.Fatal("session was not created")
	}

	if downstream != nil || upstream != nil {
		t.Fatal("connection ownership was not transferred")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyRejectsClientDuringActiveSession(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, _, _, done := newActiveProxy(
		t,
		ctx,
	)

	second, response, err := ws.Dial(
		ctx,
		proxy.URL(),
		nil,
	)

	if err == nil {
		_ = second.CloseNow()
		t.Fatal("second client was accepted")
	}

	if response == nil ||
		response.StatusCode != http.StatusConflict {
		t.Fatal("expected HTTP 409 Conflict")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyCloseActiveSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, client, peer, done := newActiveProxy(
		t,
		ctx,
	)

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrProxyClosed) {
			t.Fatalf(
				"expected ErrProxyClosed, got %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}

	_, _, err := client.Read(ctx)
	if err == nil {
		t.Fatal("downstream connection is still open")
	}

	_, _, err = peer.Read(ctx)
	if err == nil {
		t.Fatal("upstream connection is still open")
	}

	if ctx.Err() != nil {
		t.Fatal("connections did not close before deadline")
	}
}
