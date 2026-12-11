package factory

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/scenario"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestBuildWebSocketSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") !=
					"Bearer test-token" {

					http.Error(
						w,
						"Unauthorized",
						http.StatusUnauthorized,
					)
					return
				}

				conn, err := ws.Accept(w, r, nil)
				if err != nil {
					return
				}
				defer conn.CloseNow()

				if err := conn.Write(
					ctx,
					ws.MessageText,
					[]byte(`{"id":1}`),
				); err != nil {
					return
				}

				_ = conn.Close(
					ws.StatusNormalClosure,
					"",
				)
			},
		),
	)
	defer server.Close()

	document := fmt.Sprintf(`version: 1
name: websocket-events
source:
  type: websocket
  url: %q
  max_message_size: 1024
  connect_timeout: 1s
  headers:
    Authorization: Bearer test-token
  reconnect:
    enabled: true
    max_attempts: 2
sink:
  type: stdout
`, "ws"+strings.TrimPrefix(server.URL, "http"))
	sc, err := scenario.Decode(strings.NewReader(document))
	if err != nil {
		t.Fatal(err)
	}
	validated, err := sc.Validate()
	if err != nil {
		t.Fatal(err)
	}
	source, cleanup, err := BuildSource(ctx, validated.Source)
	if err != nil {
		t.Fatal(err)
	}

	if cleanup == nil {
		t.Fatal("expected cleanup function")
	}

	defer func() {
		if err := cleanup(); err != nil {
			t.Error(err)
		}
	}()

	event, err := source.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if string(event.Payload) != `{"id":1}` {
		t.Fatalf(
			"unexpected payload: %s",
			event.Payload,
		)
	}

	if string(event.Headers[transport.MessageTypeHeader]) != "text" {
		t.Fatal("unexpected message type")
	}
}
