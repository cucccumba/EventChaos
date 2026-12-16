package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestProxyHeaderForwarding(t *testing.T) {
	tests := []struct {
		name            string
		allowlist       []string
		static          http.Header
		wantAuth        string
		wantID          string
		wantCookie      string
		mutateAllowlist bool
	}{
		{
			name: "disabled by default",
		},
		{
			name:            "explicit cookie forwarding survives allowlist mutation",
			allowlist:       []string{"Cookie"},
			wantCookie:      "session=secret",
			mutateAllowlist: true,
		},
		{
			name: "explicit forwarding",
			allowlist: []string{
				"Authorization",
				"X-Request-ID",
			},
			wantAuth: "Bearer downstream",
			wantID:   "request-123",
		},
		{
			name: "static authorization precedence",
			allowlist: []string{
				"Authorization",
				"X-Request-ID",
			},
			static: http.Header{
				"Authorization": {
					"Bearer configured",
				},
			},
			wantAuth: "Bearer configured",
			wantID:   "request-123",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			received := make(chan http.Header, 1)
			accepted := make(chan *ws.Conn, 1)

			server := httptest.NewServer(
				http.HandlerFunc(
					func(w http.ResponseWriter, r *http.Request) {
						conn, err := ws.Accept(w, r, nil)
						if err != nil {
							return
						}

						received <- r.Header.Clone()
						accepted <- conn
					},
				),
			)

			defer func() {
				server.Close()

				select {
				case conn := <-accepted:
					_ = conn.CloseNow()
				default:
				}
			}()

			options := validOptions()

			options.Upstream.URL = "ws" +
				strings.TrimPrefix(
					server.URL,
					"http",
				)

			options.Upstream.ForwardHeaders =
				tt.allowlist

			options.Upstream.Headers = tt.static

			options.Downstream.ListenAddress =
				"127.0.0.1:0"

			proxy, err := New(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer proxy.Close()

			if tt.mutateAllowlist {
				tt.allowlist[0] = "Authorization"
			}

			done := runProxyAsync(ctx, proxy)

			client, _, err := ws.Dial(
				ctx,
				proxy.URL(),
				&ws.DialOptions{
					HTTPHeader: http.Header{
						"Authorization": {
							"Bearer downstream",
						},
						"X-Request-ID": {
							"request-123",
						},
						"Cookie": {
							"session=secret",
						},
					},
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseNow()

			var headers http.Header

			select {
			case headers = <-received:

			case result := <-done:
				t.Fatalf(
					"proxy failed: %v",
					result.err,
				)

			case <-ctx.Done():
				t.Fatal("upstream handshake did not complete")
			}

			if headers.Get("Authorization") != tt.wantAuth {
				t.Fatal("unexpected authorization")
			}

			if headers.Get("X-Request-ID") != tt.wantID {
				t.Fatal("unexpected request ID")
			}

			if headers.Get("Cookie") != tt.wantCookie {
				t.Fatal("unexpected cookie forwarding")
			}

			var peer *ws.Conn

			select {
			case peer = <-accepted:

			case <-ctx.Done():
				t.Fatal("upstream was not connected")
			}
			defer peer.CloseNow()

			payload := []byte("forwarded-event")

			writeMessage(
				t, ctx, client,
				ws.MessageText, payload,
			)

			assertMessage(
				t, ctx, peer,
				ws.MessageText, payload,
			)

			stopChaosProxy(t, cancel, done)
		})
	}
}
