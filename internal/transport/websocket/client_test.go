package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
)

func TestNewHTTPClientClonesTransport(t *testing.T) {
	plain := NewHTTPClient(nil)
	config := &tls.Config{ServerName: "original.example"}
	secure := NewHTTPClient(config)
	if plain.Transport == http.DefaultTransport || secure.Transport == http.DefaultTransport || plain.Transport == secure.Transport {
		t.Fatal("shared HTTP transport")
	}
	config.ServerName = "changed.example"
	transport, ok := secure.Transport.(*http.Transport)
	if !ok || transport.TLSClientConfig == nil || transport.TLSClientConfig.ServerName != "original.example" {
		t.Fatal("client did not preserve its own TLS configuration")
	}
}

func TestDialSuccess(t *testing.T) {
	ctx, url, accepted := wsutil.NewEndpoint(t)
	client, err := Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()
	peer := wsutil.WaitForConn(t, ctx, accepted)
	defer peer.CloseNow()
	if err := client.Write(ctx, ws.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	kind, data, err := peer.Read(ctx)
	if err != nil || kind != ws.MessageText || string(data) != "hello" {
		t.Fatalf("received %q (%v), error %v", data, kind, err)
	}
}

func TestDialErrorRedactsCredentials(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "denied", status)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			url := wsutil.URL(server) + "/?token=very-secret"
			_, err := Dial(ctx, url, nil)
			var dialErr *DialError
			if !errors.As(err, &dialErr) || dialErr.StatusCode != status || !errors.Is(err, ws.ErrBadStatus) {
				t.Fatalf("expected HTTP %d DialError, got %v", status, err)
			}
			if strings.Contains(err.Error(), "very-secret") {
				t.Fatal("dial error leaked URL credentials")
			}
		})
	}
}

func TestDialCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Dial(ctx, "ws://127.0.0.1:0/?token=secret", nil)
	var dialErr *DialError
	if !errors.As(err, &dialErr) || dialErr.StatusCode != 0 || !errors.Is(err, context.Canceled) || err.Error() != "dial websocket: connection failed" {
		t.Fatalf("expected canceled DialError without HTTP status, got %v", err)
	}
}
