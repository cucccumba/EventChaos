package websocket

import (
	"bytes"
	"context"
	"errors"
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
		done <- proxy.Run(ctx)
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
