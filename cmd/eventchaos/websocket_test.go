package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/report"
	sourcews "github.com/cucccumba/eventchaos/internal/source/websocket"
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestCLIDialFailureRedactsToken(t *testing.T) {
	const childScenario = "EVENTCHAOS_TEST_DIAL_FAILURE_SCENARIO"
	if path := os.Getenv(childScenario); path != "" {
		os.Args = []string{"eventchaos", "run", path}
		main()
		return
	}

	const secret = "fake-ci-token-947"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A dropped HTTP connection produces a transport error containing the URL.
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	defer server.Close()
	t.Setenv("EVENTCHAOS_TEST_WS_URL", "ws"+strings.TrimPrefix(server.URL, "http")+"/events?token="+secret)
	path := webSocketScenarioFile(t, false, time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCLIDialFailureRedactsToken$")
	cmd.Env = append(os.Environ(), childScenario+"="+path)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(stderr.String(), "dial websocket") {
		t.Fatalf("expected CLI dial failure, got %v, stderr %q", err, stderr.String())
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatal("stderr exposed the query token")
	}
}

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
		SourceOptions: transport.SourceOptions{
			URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
			Reconnect: transport.ReconnectOptions{
				Enabled: true, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 2,
			},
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
				SourceOptions: transport.SourceOptions{
					URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
					Reconnect: transport.ReconnectOptions{
						Enabled: true, InitialDelay: time.Hour, MaxDelay: time.Hour,
					},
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
		SourceOptions: transport.SourceOptions{
			URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024,
			ConnectTimeout: 100 * time.Millisecond,
		},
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

func TestCLIWebSocketSinkScenario(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	eventsPath := filepath.Join(
		t.TempDir(), "events.jsonl",
	)

	if err := os.WriteFile(
		eventsPath,
		[]byte("{\"id\":1}\n{\"id\":2}\n"),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	address, err := wsutil.FreeAddress()
	if err != nil {
		t.Fatal(err)
	}

	path := writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: websocket-sink-integration
seed: 42

source:
  type: jsonl
  path: %q

transforms:
  - type: duplicate
    probability: 1.0

sink:
  type: websocket
  listen_address: %q
  path: /events
  accept_timeout: 3s
`, eventsPath, address))

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var stdout bytes.Buffer
	var stderr bytes.Buffer

	finished := make(chan error, 1)

	go func() {
		finished <- runCLI(
			ctx,
			[]string{
				"run",
				path,
				"--report",
				reportPath,
			},
			&stdout,
			&stderr,
		)
	}()

	conn, err := wsutil.DialWhenReady(
		ctx,
		"ws://"+address+"/events",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	for _, want := range []string{
		`{"id":1}`,
		`{"id":1}`,
		`{"id":2}`,
		`{"id":2}`,
	} {
		kind, payload, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if kind != ws.MessageText ||
			string(payload) != want {
			t.Fatalf(
				"unexpected message: %v %q",
				kind, payload,
			)
		}
	}

	_, _, err = conn.Read(ctx)

	if ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf(
			"expected normal closure, got %v",
			err,
		)
	}

	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal("CLI did not finish")
	}

	if stdout.Len() != 0 {
		t.Fatal("unexpected stdout events")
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

	if result.Stats.InputEvents != 2 ||
		result.Stats.PublishedEvents != 4 {
		t.Fatalf(
			"unexpected execution stats: %+v",
			result.Stats,
		)
	}
}

func TestCLIWebSocketRelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	messages := []struct {
		kind    ws.MessageType
		payload []byte
	}{
		{ws.MessageText, []byte(`{"id": 1}`)},
		{ws.MessageBinary, []byte{0xff, 0x00, 0x80}},
		{ws.MessageText, []byte("last\n")},
	}

	upstreamDone := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			upstreamDone <- err
			return
		}
		defer conn.CloseNow()

		for _, msg := range messages {
			if err := conn.Write(ctx, msg.kind, msg.payload); err != nil {
				upstreamDone <- err
				return
			}
		}
		upstreamDone <- conn.Close(ws.StatusNormalClosure, "")
	}))
	defer server.Close()

	address, err := wsutil.FreeAddress()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_UPSTREAM_URL", "ws"+strings.TrimPrefix(server.URL, "http"))
	t.Setenv("TEST_DOWNSTREAM_ADDRESS", address)

	path := filepath.Join("..", "..", "examples", "scenarios", "websocket", "relay.yaml")
	reportPath := filepath.Join(t.TempDir(), "report.json")
	finished := make(chan error, 1)
	go func() {
		finished <- runCLI(ctx, []string{"run", path, "--report", reportPath}, io.Discard, io.Discard)
	}()

	conn, err := wsutil.DialWhenReady(ctx, "ws://"+address+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	for i, want := range messages {
		for copyIndex := range 2 {
			kind, payload, err := conn.Read(ctx)
			if err != nil {
				t.Fatalf("read message %d copy %d: %v", i, copyIndex, err)
			}
			if kind != want.kind || !bytes.Equal(payload, want.payload) {
				t.Fatalf("message %d copy %d: got %v %q, want %v %q", i, copyIndex, kind, payload, want.kind, want.payload)
			}
		}
	}
	if _, _, err := conn.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("expected normal downstream closure, got %v", err)
	}

	select {
	case err := <-upstreamDone:
		if err != nil {
			t.Fatalf("upstream: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not finish")
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("CLI did not finish")
	}
	result := readExecutionReport(t, reportPath)
	if result.Status != report.StatusSuccess || result.Stats.InputEvents != 3 || result.Stats.PublishedEvents != 6 {
		t.Fatalf("unexpected relay report: status %s, stats %+v", result.Status, result.Stats)
	}
}

func writeWebSocketSinkScenario(t *testing.T, address, options string) string {
	t.Helper()
	events := filepath.Join(t.TempDir(), "events.jsonl")
	if err := os.WriteFile(events, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return writeScenarioFile(t, fmt.Sprintf(`version: 1
name: websocket-sink
source:
  type: jsonl
  path: %q
sink:
  type: websocket
  listen_address: %q
  path: /events
%s
`, events, address, options))
}

func TestCLIWebSocketSecureSink(t *testing.T) {
	testCLIWebSocketTLSSink(t, false)
}

func TestCLIWebSocketMutualTLSSink(t *testing.T) {
	testCLIWebSocketTLSSink(t, true)
}

func testCLIWebSocketTLSSink(t *testing.T, mutual bool) {
	t.Helper()
	dir := t.TempDir()
	writePEM := func(name, kind string, der []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	server := tlsutil.NewCertificate(t, x509.ExtKeyUsageServerAuth)
	key, err := x509.MarshalPKCS8PrivateKey(server.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	options := fmt.Sprintf("  tls:\n    cert_file: %q\n    key_file: %q\n",
		writePEM("server.pem", "CERTIFICATE", server.Leaf.Raw), writePEM("server.key", "PRIVATE KEY", key))
	clientConfig := &tls.Config{RootCAs: tlsutil.TrustPool(server)}
	if mutual {
		client := tlsutil.NewCertificate(t, x509.ExtKeyUsageClientAuth)
		options += fmt.Sprintf("    require_client_cert: true\n    client_ca_file: %q\n",
			writePEM("client.pem", "CERTIFICATE", client.Leaf.Raw))
		clientConfig.Certificates = []tls.Certificate{client}
	}
	address, err := wsutil.FreeAddress()
	if err != nil {
		t.Fatal(err)
	}
	path := writeWebSocketSinkScenario(t, address, options)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- runCLI(ctx, []string{"run", path}, io.Discard, io.Discard)
	}()
	dial := func(config *tls.Config) (*ws.Conn, error) {
		return wsutil.DialWhenReady(ctx, "wss://"+address+"/events", &ws.DialOptions{
			HTTPClient: &http.Client{Transport: &http.Transport{TLSClientConfig: config}},
		})
	}
	if mutual {
		if conn, err := dial(&tls.Config{RootCAs: clientConfig.RootCAs}); err == nil {
			conn.CloseNow()
			t.Fatal("sink accepted a client without a certificate")
		}
	}
	conn, err := dial(clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	kind, payload, err := conn.Read(ctx)
	if err != nil || kind != ws.MessageText || string(payload) != `{"id":1}` {
		t.Fatalf("read event: got %v %q, error %v", kind, payload, err)
	}
	if _, _, err := conn.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("expected normal closure, got %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestCLIWebSocketSinkInvalidTLS(t *testing.T) {
	dir := t.TempDir()
	path := writeWebSocketSinkScenario(t, "127.0.0.1:0", fmt.Sprintf(
		"  tls:\n    cert_file: %q\n    key_file: %q", filepath.Join(dir, "missing.pem"), filepath.Join(dir, "missing.key")))
	err := runCLI(t.Context(), []string{"run", path}, io.Discard, io.Discard)
	if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "load server certificate") {
		t.Fatalf("expected missing server certificate error, got %v", err)
	}
}

func TestCLIWebSocketSinkAcceptTimeout(t *testing.T) {
	path := writeWebSocketSinkScenario(t, "127.0.0.1:0", "  accept_timeout: 50ms")
	reportPath := filepath.Join(t.TempDir(), "report.json")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := runCLI(ctx, []string{"run", path, "--report", reportPath}, io.Discard, io.Discard)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expected sink accept timeout, got %v (context %v)", err, ctx.Err())
	}
	result := readExecutionReport(t, reportPath)
	if result.Status != report.StatusTimeout || result.Error == nil || result.Error.Code != "deadline_exceeded" {
		t.Fatalf("unexpected timeout report: status %s, error %+v", result.Status, result.Error)
	}
}

func TestCLIValidateWebSocketSink(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	path := writeWebSocketSinkScenario(t, listener.Addr().String(), "")
	var output bytes.Buffer
	if err := runCLI(t.Context(), []string{"validate", path}, &output, io.Discard); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `Scenario "websocket-sink" is valid.`) {
		t.Fatalf("unexpected validation output: %q", output.String())
	}
}
