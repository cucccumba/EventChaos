package factory

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/scenario"
	scenariotls "github.com/cucccumba/eventchaos/internal/scenario/tls"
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

func TestBuildWebSocketSourceTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	peerClosed := make(chan error, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		if err := conn.Write(ctx, ws.MessageText, []byte("secure event")); err != nil {
			return
		}
		_, _, err = conn.Read(ctx)
		peerClosed <- err
	}))
	defer server.Close()

	var cfg scenario.WebSocketSourceConfig
	cfg.URL = "wss" + strings.TrimPrefix(server.URL, "https")
	cfg.MaxMessageSize = 1024

	t.Run("untrusted certificate", func(t *testing.T) {
		source, cleanup, err := BuildSource(ctx, cfg)
		var unknownCA x509.UnknownAuthorityError
		if !errors.As(err, &unknownCA) {
			t.Fatalf("BuildSource() error = %v, want unknown certificate authority", err)
		}
		if source != nil || cleanup != nil {
			t.Fatal("expected no source or cleanup after handshake failure")
		}
	})

	t.Run("custom CA and cleanup", func(t *testing.T) {
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
		if err := os.WriteFile(caFile, cert, 0600); err != nil {
			t.Fatal(err)
		}
		cfg.TLS = &scenariotls.Config{CAFile: caFile}
		source, cleanup, err := BuildSource(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if cleanup == nil {
			t.Fatal("expected cleanup function")
		}
		defer func() {
			if err := cleanup(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-peerClosed:
				if ws.CloseStatus(err) != ws.StatusNormalClosure {
					t.Errorf("peer read error = %v, want normal closure", err)
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for peer to observe cleanup")
			}
		}()
		event, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if string(event.Payload) != "secure event" {
			t.Fatalf("unexpected payload: %q", event.Payload)
		}
	})
}

func TestBuildWebSocketSourceInvalidTLS(t *testing.T) {
	var connected atomic.Bool
	server := httptest.NewUnstartedServer(nil)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connected.Store(true)
		}
	}
	server.StartTLS()
	defer server.Close()

	var cfg scenario.WebSocketSourceConfig
	cfg.URL = "wss" + strings.TrimPrefix(server.URL, "https")
	cfg.MaxMessageSize = 1024
	cfg.TLS = &scenariotls.Config{CAFile: filepath.Join(t.TempDir(), "missing.pem")}
	source, cleanup, err := BuildSource(context.Background(), cfg)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("BuildSource() error = %v, want missing CA file", err)
	}
	if source != nil || cleanup != nil || connected.Load() {
		t.Fatal("invalid TLS configuration produced a source, cleanup, or connection")
	}
}
