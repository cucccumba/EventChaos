package websocket

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestReaderPreservesMessageTypes(t *testing.T) {
	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err == nil {
			accepted <- conn
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := ws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	peer := <-accepted
	defer peer.CloseNow()

	reader := NewReader(ReadBufferLimits{MaxEvents: 4, MaxBytes: 1024})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		reader.Run(client)
	}()
	defer func() {
		client.CloseNow()
		<-readerDone
	}()

	for _, message := range []struct {
		kind ws.MessageType
		data []byte
	}{
		{ws.MessageText, []byte("hello")},
		{ws.MessageBinary, []byte{0, 1, 255}},
	} {
		if err := peer.Write(ctx, message.kind, message.data); err != nil {
			t.Fatal(err)
		}
		ev, err := reader.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(ev.Payload, message.data) {
			t.Fatalf("payload: got %v, want %v", ev.Payload, message.data)
		}
		if string(ev.Headers[MessageTypeHeader]) != map[ws.MessageType]string{
			ws.MessageText:   "text",
			ws.MessageBinary: "binary",
		}[message.kind] {
			t.Fatalf("incorrect message type header: %q", ev.Headers[MessageTypeHeader])
		}
	}
}

func TestReaderNextCancellation(t *testing.T) {
	reader := NewReader(ReadBufferLimits{MaxEvents: 1, MaxBytes: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := reader.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Next error = %v, want cancellation", err)
	}
}

func TestReaderOverflowDrainsBufferedMessages(t *testing.T) {
	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err == nil {
			accepted <- conn
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, _, err := ws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	peer := <-accepted
	defer peer.CloseNow()

	reader := NewReader(ReadBufferLimits{MaxEvents: 1, MaxBytes: 10})
	done := make(chan struct{})
	go func() {
		defer close(done)
		reader.Run(client)
	}()
	defer func() {
		client.CloseNow()
		<-done
	}()

	if err := peer.Write(ctx, ws.MessageBinary, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte("second")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("reader did not terminate on queue overflow")
	}
	ev, err := reader.Next(ctx)
	if err != nil || string(ev.Payload) != "first" {
		t.Fatalf("buffered event = %q, error = %v", ev.Payload, err)
	}
	if _, err := reader.Next(ctx); !errors.Is(err, ErrReadQueueFull) {
		t.Fatalf("Next error = %v, want queue full", err)
	}
}

func TestDialErrorRedactsCredentials(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "denied", http.StatusUnauthorized)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/?token=very-secret"
	_, err := Dial(ctx, url, nil)
	if err == nil {
		t.Fatal("expected dial failure")
	}
	var dialErr *DialError
	if !errors.As(err, &dialErr) || dialErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 DialError, got %v", err)
	}
	if strings.Contains(err.Error(), "very-secret") {
		t.Fatalf("dial error leaked URL credentials: %s", err)
	}
}
