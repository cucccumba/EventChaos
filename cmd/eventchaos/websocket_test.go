package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/cucccumba/eventchaos/internal/report"
	sourcews "github.com/cucccumba/eventchaos/internal/source/websocket"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestCLIWebSocketScenario(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	serverErrors := make(chan error, 1)

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serverErrors <- handleWebSocketScenario(
				ctx, w, r,
			)
		}),
	)
	defer server.Close()

	t.Setenv(
		"EVENTCHAOS_TEST_WS_URL",
		"ws"+strings.TrimPrefix(server.URL, "http"),
	)

	path := webSocketScenarioFile(t, false, 2*time.Second)

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var output bytes.Buffer
	var diagnostics bytes.Buffer

	err := runCLI(
		ctx,
		[]string{
			"run",
			path,
			"--report",
			reportPath,
		},
		&output,
		&diagnostics,
	)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-serverErrors:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal("server did not finish")
	}

	expected := "{\"id\":1}\n" +
		"{\"id\":1}\n" +
		"{\"id\":2}\n" +
		"{\"id\":2}\n"

	if output.String() != expected {
		t.Fatalf(
			"unexpected output: %q",
			output.String(),
		)
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}

	var result report.ExecutionReport

	if err := json.Unmarshal(
		data, &result,
	); err != nil {
		t.Fatal(err)
	}

	if result.Status != report.StatusSuccess {
		t.Fatalf(
			"unexpected status: %s",
			result.Status,
		)
	}

	if result.Stats.InputEvents != 2 {
		t.Fatal("expected 2 input events")
	}

	if result.Stats.PublishedEvents != 4 {
		t.Fatal("expected 4 published events")
	}

	if len(result.Stats.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	transformer := result.Stats.Transformers[0]

	if transformer.AddedEvents != 2 {
		t.Fatal("expected 2 duplicated events")
	}
}

func handleWebSocketScenario(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) error {
	conn, err := ws.Accept(w, r, nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()

	if err := readSubscription(ctx, conn); err != nil {
		return err
	}

	messages := []string{
		`{"id":1}`,
		`{"status":"success"}`,
		`{"id":2}`,
	}

	for _, message := range messages {
		if err := conn.Write(
			ctx,
			ws.MessageText,
			[]byte(message),
		); err != nil {
			return err
		}
	}

	return conn.Close(
		ws.StatusNormalClosure,
		"",
	)
}

func readSubscription(ctx context.Context, conn *ws.Conn) error {
	messageType, payload, err := conn.Read(ctx)
	if err != nil {
		return err
	}

	if messageType != ws.MessageText ||
		string(payload) != `{"action":"subscribe"}` {
		return fmt.Errorf(
			"unexpected subscription message",
		)
	}

	return nil
}

func webSocketScenarioFile(t *testing.T, reconnect bool, timeout time.Duration) string {
	t.Helper()
	return writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: websocket-integration
seed: 42

source:
  type: websocket
  url: "${EVENTCHAOS_TEST_WS_URL}"

  reconnect:
    enabled: %t
    initial_delay: 1ms
    max_attempts: 1

  initialization:
    steps:
      - message:
          type: text
          payload: '{"action":"subscribe"}'

        response:
          type: json
          match:
            - path: status
              expected: "success"

          reject:
            - path: status
              expected: denied

        response_timeout: %s

transforms:
  - type: duplicate
    probability: 1.0

sink:
  type: stdout
`, reconnect, timeout))
}

func TestCLIWebSocketInitializationFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response string
		timeout  time.Duration
		want     error
	}{
		{"rejected", `{"status":"denied"}`, 2 * time.Second, transport.ErrInitializationRejected},
		{"response timeout", "", 100 * time.Millisecond, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			subscribed := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := ws.Accept(w, r, nil)
				if err != nil {
					subscribed <- err
					return
				}
				defer conn.CloseNow()
				err = readSubscription(ctx, conn)
				if err == nil && tc.response != "" {
					err = conn.Write(ctx, ws.MessageText, []byte(tc.response))
				}
				subscribed <- err
				if err == nil {
					_, _, _ = conn.Read(ctx)
				}
			}))
			defer server.Close()
			t.Setenv("EVENTCHAOS_TEST_WS_URL", "ws"+strings.TrimPrefix(server.URL, "http"))
			path := webSocketScenarioFile(t, false, tc.timeout)
			var output bytes.Buffer
			err := runCLI(ctx, []string{"run", path}, &output, io.Discard)
			if !errors.Is(err, tc.want) || ctx.Err() != nil {
				t.Fatalf("expected initialization error %v, got %v (test context: %v)", tc.want, err, ctx.Err())
			}
			select {
			case err := <-subscribed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("server did not receive subscription")
			}
			if output.Len() != 0 {
				t.Fatalf("unexpected events: %q", output.String())
			}
		})
	}
}

func TestCLIWebSocketReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		attempt := connections.Add(1)
		if err := readSubscription(ctx, conn); err != nil {
			t.Error(err)
			return
		}
		for _, payload := range []string{`{"status":"success"}`, fmt.Sprintf(`{"id":%d}`, attempt)} {
			if err := conn.Write(ctx, ws.MessageText, []byte(payload)); err != nil {
				t.Error(err)
				return
			}
		}
		status := ws.StatusNormalClosure
		if attempt == 1 {
			status = ws.StatusServiceRestart
		}
		conn.Close(status, "")
	}))
	defer server.Close()
	t.Setenv("EVENTCHAOS_TEST_WS_URL", "ws"+strings.TrimPrefix(server.URL, "http"))
	path := webSocketScenarioFile(t, true, 2*time.Second)
	var output bytes.Buffer
	if err := runCLI(ctx, []string{"run", path}, &output, io.Discard); err != nil {
		t.Fatal(err)
	}
	if connections.Load() != 2 || output.String() != "{\"id\":1}\n{\"id\":1}\n{\"id\":2}\n{\"id\":2}\n" {
		t.Fatalf("got %d connections and output %q", connections.Load(), output.String())
	}
}

func TestWebSocketReconnectExhausted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) > 1 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close(ws.StatusServiceRestart, "")
	}))
	defer server.Close()
	source, err := sourcews.New(ctx, sourcews.Options{
		URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
		Reconnect: sourcews.ReconnectOptions{
			Enabled: true, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 2,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	_, err = source.Next(ctx)
	if !errors.Is(err, ws.ErrBadStatus) || !strings.Contains(err.Error(), "reconnect attempts exhausted") {
		t.Fatalf("expected exhausted retries wrapping handshake error, got %v", err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("got %d handshakes, want initial handshake plus two retries", got)
	}
}

func TestWebSocketCloseDuringNext(t *testing.T) {
	for _, phase := range []string{"read", "backoff"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ready := make(chan error, 1)
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				conn, err := ws.Accept(w, r, nil)
				if err != nil {
					ready <- err
					return
				}
				defer conn.CloseNow()
				closed := conn.CloseRead(ctx)
				if phase == "read" {
					// Receiving a pong requires Next to be reading.
					ready <- conn.Ping(ctx)
					<-closed.Done()
					return
				}
				ready <- conn.Close(ws.StatusServiceRestart, "")
			}))
			defer server.Close()
			source, err := sourcews.New(ctx, sourcews.Options{
				URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
				Reconnect: sourcews.ReconnectOptions{
					Enabled: true, InitialDelay: time.Hour, MaxDelay: time.Hour,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			done := make(chan error, 1)
			go func() {
				_, err := source.Next(ctx)
				done <- err
			}()
			select {
			case err := <-ready:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if phase == "backoff" {
				// After the restart handshake, Next must stay pending in the retry delay.
				select {
				case err := <-done:
					t.Fatalf("Next returned before Close: %v", err)
				case <-time.After(20 * time.Millisecond):
				}
			}
			if err := source.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) && !errors.Is(err, net.ErrClosed) {
					t.Fatalf("expected interrupted Next, got %v", err)
				}
			case <-ctx.Done():
				t.Fatal("Close did not unblock Next")
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("got %d handshakes, want one", got)
			}
		})
	}
}

func TestWebSocketConnectionTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	source, err := sourcews.New(ctx, sourcews.Options{
		URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
		ConnectTimeout: 100 * time.Millisecond,
	})
	if source != nil {
		defer source.Close()
	}
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expected connection timeout, got %v (parent context: %v)", err, ctx.Err())
	}
	select {
	case <-started:
	default:
		t.Fatal("handshake never reached the server")
	}
}
