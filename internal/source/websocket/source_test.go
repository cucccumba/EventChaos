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

func TestSourceNext(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			conn, err := ws.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer conn.CloseNow()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			if err := conn.Write(
				ctx,
				ws.MessageText,
				[]byte("hello"),
			); err != nil {
				return
			}

			if err := conn.Write(
				ctx,
				ws.MessageBinary,
				[]byte{0x01, 0x02},
			); err != nil {
				return
			}

			_ = conn.Close(ws.StatusNormalClosure, "")
		}),
	)
	defer server.Close()

	url := "ws" + strings.TrimPrefix(
		server.URL, "http",
	)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, url, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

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

	_, err = source.Next(ctx)

	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}
