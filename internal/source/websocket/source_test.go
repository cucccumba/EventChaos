package websocket

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func newTestSource(t *testing.T, limit int64) (context.Context, *Source, *ws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)

	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err == nil {
			accepted <- conn
		}
	}))
	t.Cleanup(server.Close)
	source, err := New(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.conn.CloseNow() })
	peer := <-accepted
	t.Cleanup(func() { peer.CloseNow() })
	return ctx, source, peer
}

func TestSourceNext(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	if err := peer.Write(ctx, ws.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte{0x01, 0x02}); err != nil {
		t.Fatal(err)
	}

	expected := []struct {
		payload     []byte
		messageType string
	}{
		{[]byte("hello"), "text"},
		{[]byte{0x01, 0x02}, "binary"},
	}

	for _, want := range expected {
		got, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(got.Payload, want.payload) {
			t.Errorf(
				"payload = %v, want %v",
				got.Payload,
				want.payload,
			)
		}

		gotType := string(
			got.Headers[transport.MessageTypeHeader],
		)

		if gotType != want.messageType {
			t.Errorf(
				"message type = %s, want %s",
				gotType,
				want.messageType,
			)
		}
	}

	go peer.Close(ws.StatusNormalClosure, "")
	_, err := source.Next(ctx)

	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestSourceReadLimit(t *testing.T) {
	ctx, source, peer := newTestSource(t, 4)
	if err := peer.Write(ctx, ws.MessageText, []byte("12345")); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Next(ctx); !errors.Is(err, ws.ErrMessageTooBig) {
		t.Fatalf("Next() error = %v, want ErrMessageTooBig", err)
	}
}

func TestSourceCancellation(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := source.Next(readCtx)
		result <- err
	}()

	// The pong confirms Next is reading while the peer withholds application data.
	peer.CloseRead(ctx)
	if err := peer.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Next() error = %v, want context.Canceled", err)
		}
	case <-ctx.Done():
		t.Fatal("Next() stayed blocked after cancellation")
	}
}

func TestSourceUnexpectedClose(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	go peer.Close(ws.StatusInternalError, "server failure")
	_, err := source.Next(ctx)
	if errors.Is(err, io.EOF) || ws.CloseStatus(err) != ws.StatusInternalError {
		t.Fatalf("Next() error = %v, want internal-error close", err)
	}
}

func TestToEventRejectsInvalidType(t *testing.T) {
	if _, err := transport.ToEvent(ws.MessageType(0), nil); err == nil {
		t.Fatal("ToEvent() accepted an unsupported message type")
	}
}
