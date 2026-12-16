package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/report"
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
)

type proxyDiagnostics struct {
	bytes.Buffer

	listening chan string
	notified  bool
}

func newProxyDiagnostics() *proxyDiagnostics {
	return &proxyDiagnostics{
		listening: make(chan string, 1),
	}
}

func (d *proxyDiagnostics) Write(
	data []byte,
) (int, error) {
	n, err := d.Buffer.Write(data)

	if !d.notified {
		const prefix = "WebSocket proxy listening at "

		for _, line := range strings.Split(
			d.Buffer.String(), "\n",
		) {
			if strings.HasPrefix(line, prefix) {
				d.listening <- strings.TrimPrefix(
					line, prefix,
				)

				d.notified = true
				break
			}
		}
	}

	return n, err
}

func waitProxyListening(
	t *testing.T,
	ctx context.Context,
	diagnostics *proxyDiagnostics,
	done <-chan error,
) string {
	t.Helper()

	select {
	case endpoint := <-diagnostics.listening:
		return endpoint

	case err := <-done:
		t.Fatalf(
			"proxy exited before listening: %v",
			err,
		)

	case <-ctx.Done():
		t.Fatal("proxy did not initialize listener")
	}

	return ""
}

func waitProxyCLI(
	t *testing.T,
	ctx context.Context,
	done <-chan error,
) error {
	t.Helper()

	select {
	case err := <-done:
		return err

	case <-ctx.Done():
		t.Fatal("proxy CLI did not finish")
		return ctx.Err()
	}
}

func handleProxyTestUpstream(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) error {
	conn, err := ws.Accept(w, r, nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()

	for range 2 {
		kind, payload, err := conn.Read(ctx)
		if err != nil {
			return err
		}

		if kind != ws.MessageText ||
			string(payload) != "request" {
			return errors.New(
				"unexpected upstream message",
			)
		}
	}

	if err := conn.Write(
		ctx,
		ws.MessageBinary,
		[]byte{0xff, 0x00, 0x80},
	); err != nil {
		return err
	}

	return conn.Close(
		ws.StatusNormalClosure,
		"",
	)
}

func TestCLIWebSocketProxyScenario(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	upstreamDone := make(chan error, 1)

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				upstreamDone <- handleProxyTestUpstream(
					ctx, w, r,
				)
			},
		),
	)
	defer server.Close()

	t.Setenv(
		"TEST_PROXY_UPSTREAM_URL",
		"ws"+strings.TrimPrefix(
			server.URL, "http",
		),
	)

	path := writeScenarioFile(t, `
version: 1
name: websocket-proxy-integration
seed: 42

proxy:
  type: websocket

  upstream:
    url: "${TEST_PROXY_UPSTREAM_URL}"

  downstream:
    listen_address: "127.0.0.1:0"
    accept_timeout: 5s

  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1.0
`)

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var stdout bytes.Buffer
	diagnostics := newProxyDiagnostics()

	done := make(chan error, 1)

	go func() {
		done <- runCLI(
			ctx,
			[]string{
				"run", path,
				"--report", reportPath,
			},
			&stdout,
			diagnostics,
		)
	}()

	endpoint := waitProxyListening(
		t, ctx, diagnostics, done,
	)

	client, _, err := ws.Dial(
		ctx,
		endpoint,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	if err := client.Write(
		ctx,
		ws.MessageText,
		[]byte("request"),
	); err != nil {
		t.Fatal(err)
	}

	kind, payload, err := client.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if kind != ws.MessageBinary ||
		!bytes.Equal(
			payload,
			[]byte{0xff, 0x00, 0x80},
		) {
		t.Fatal("unexpected downstream response")
	}

	if _, _, err := client.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf(
			"expected normal closure, got %v",
			err,
		)
	}

	select {
	case err := <-upstreamDone:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal("upstream did not finish")
	}

	if err := waitProxyCLI(
		t, ctx, done,
	); err != nil {
		t.Fatal(err)
	}

	if stdout.Len() != 0 {
		t.Fatal("proxy wrote events to stdout")
	}

	result := readExecutionReport(
		t,
		reportPath,
	)

	assertProxyScenarioReport(t, result)

	if !strings.Contains(
		diagnostics.String(),
		"Reason: normal_close",
	) {
		t.Fatal("missing CLI termination information")
	}
}

func assertProxyScenarioReport(
	t *testing.T,
	result report.ExecutionReport,
) {
	t.Helper()

	if result.Mode != "proxy" {
		t.Fatal("unexpected execution mode")
	}

	if result.Status != report.StatusSuccess {
		t.Fatalf(
			"unexpected execution status: %s",
			result.Status,
		)
	}

	if result.Seed == nil || *result.Seed != 42 {
		t.Fatal("unexpected scenario seed")
	}

	if result.Stats != nil {
		t.Fatal("unexpected streaming statistics")
	}

	if result.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}

	stats := result.ProxyStats

	if !stats.SessionStarted {
		t.Fatal("session was not started")
	}

	requests := stats.DownstreamToUpstream
	responses := stats.UpstreamToDownstream

	if requests.InputEvents != 1 ||
		requests.PublishedEvents != 2 {
		t.Fatalf(
			"unexpected request statistics: %+v",
			requests,
		)
	}

	if responses.InputEvents != 1 ||
		responses.PublishedEvents != 1 {
		t.Fatalf(
			"unexpected response statistics: %+v",
			responses,
		)
	}

	if len(requests.Transformers) != 1 {
		t.Fatal("missing request transformer")
	}

	if requests.Transformers[0].AddedEvents != 1 {
		t.Fatal("unexpected duplicate metrics")
	}

	if len(responses.Transformers) != 0 {
		t.Fatal("unexpected response transformers")
	}

	if requests.Seed == responses.Seed {
		t.Fatal("directional seeds must differ")
	}

	if stats.Termination.Reason != "normal_close" {
		t.Fatal("unexpected termination reason")
	}

	if stats.Termination.Endpoint != "upstream" {
		t.Fatal("unexpected termination endpoint")
	}

	if stats.Termination.CloseCode == nil ||
		*stats.Termination.CloseCode != 1000 {
		t.Fatal("unexpected close code")
	}
}

func TestCLIWebSocketProxyUpstreamFailure(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	const secret = "test-secret-token"

	server := httptest.NewServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				http.Error(
					w,
					"unauthorized",
					http.StatusUnauthorized,
				)
			},
		),
	)
	defer server.Close()

	t.Setenv(
		"TEST_PROXY_UPSTREAM_URL",
		"ws"+strings.TrimPrefix(
			server.URL,
			"http",
		)+"?token="+secret,
	)

	path := writeScenarioFile(t, `
version: 1
name: proxy-upstream-failure

proxy:
  type: websocket

  upstream:
    url: "${TEST_PROXY_UPSTREAM_URL}"

  downstream:
    listen_address: "127.0.0.1:0"
`)

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var stdout bytes.Buffer
	diagnostics := newProxyDiagnostics()

	done := make(chan error, 1)

	go func() {
		done <- runCLI(
			ctx,
			[]string{
				"run", path,
				"--report", reportPath,
			},
			&stdout,
			diagnostics,
		)
	}()

	endpoint := waitProxyListening(
		t, ctx, diagnostics, done,
	)

	client, _, err := ws.Dial(
		ctx,
		endpoint,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	err = waitProxyCLI(t, ctx, done)

	if err == nil {
		t.Fatal("expected upstream handshake failure")
	}

	if strings.Contains(err.Error(), secret) {
		t.Fatal("execution error exposed token")
	}

	if strings.Contains(
		diagnostics.String(),
		secret,
	) {
		t.Fatal("CLI diagnostics exposed token")
	}

	result := readExecutionReport(
		t,
		reportPath,
	)

	if result.Status != report.StatusFailed {
		t.Fatal("unexpected report status")
	}

	if result.ProxyStats == nil {
		t.Fatal("missing partial proxy statistics")
	}

	if result.ProxyStats.SessionStarted {
		t.Fatal("session unexpectedly started")
	}

	termination := result.ProxyStats.Termination

	if termination.Reason !=
		"upstream_connect_failure" {
		t.Fatal("unexpected termination reason")
	}

	if termination.Phase != "upstream_connect" {
		t.Fatal("unexpected termination phase")
	}

	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(data, []byte(secret)) {
		t.Fatal("JSON report exposed sensitive token")
	}
}

func TestCLIWebSocketProxyAcceptTimeout(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	path := writeScenarioFile(t, `
version: 1
name: proxy-accept-timeout

proxy:
  type: websocket

  upstream:
    url: ws://127.0.0.1:9090/events

  downstream:
    listen_address: "127.0.0.1:0"
    accept_timeout: 100ms
`)

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var stdout bytes.Buffer
	diagnostics := newProxyDiagnostics()

	err := runCLI(
		ctx,
		[]string{
			"run", path,
			"--report", reportPath,
		},
		&stdout,
		diagnostics,
	)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error: %v", err)
	}

	if ctx.Err() != nil {
		t.Fatal("parent context unexpectedly expired")
	}

	result := readExecutionReport(
		t,
		reportPath,
	)

	if result.Status != report.StatusTimeout {
		t.Fatal("unexpected report status")
	}

	if result.ProxyStats == nil {
		t.Fatal("missing partial statistics")
	}

	if result.ProxyStats.SessionStarted {
		t.Fatal("unexpected active session")
	}

	if result.ProxyStats.Termination.Reason !=
		"accept_timeout" {
		t.Fatal("unexpected termination reason")
	}

	select {
	case endpoint := <-diagnostics.listening:
		assertProxyListenerReleased(t, endpoint)

	default:
		t.Fatal("missing startup notification")
	}
}

func assertProxyListenerReleased(
	t *testing.T,
	endpoint string,
) {
	t.Helper()

	parsed, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen(
		"tcp",
		parsed.Host,
	)
	if err != nil {
		t.Fatalf(
			"proxy listener was not released: %v",
			err,
		)
	}
	defer listener.Close()
}

func writeProxyPEM(
	t *testing.T,
	dir string,
	name string,
	kind string,
	der []byte,
) string {
	t.Helper()

	path := filepath.Join(dir, name)

	data := pem.EncodeToMemory(
		&pem.Block{
			Type:  kind,
			Bytes: der,
		},
	)

	if err := os.WriteFile(
		path,
		data,
		0600,
	); err != nil {
		t.Fatal(err)
	}

	return path
}

func writeProxyCertificate(
	t *testing.T,
	dir string,
	name string,
	cert tls.Certificate,
) (string, string) {
	t.Helper()

	key, err := x509.MarshalPKCS8PrivateKey(
		cert.PrivateKey,
	)
	if err != nil {
		t.Fatal(err)
	}

	certFile := writeProxyPEM(
		t, dir,
		name+".pem",
		"CERTIFICATE",
		cert.Leaf.Raw,
	)

	keyFile := writeProxyPEM(
		t, dir,
		name+".key",
		"PRIVATE KEY",
		key,
	)

	return certFile, keyFile
}

func TestCLIWebSocketProxyTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	dir := t.TempDir()

	upstreamServerCert := tlsutil.NewCertificate(
		t, x509.ExtKeyUsageServerAuth,
	)

	upstreamClientCert := tlsutil.NewCertificate(
		t, x509.ExtKeyUsageClientAuth,
	)

	downstreamServerCert := tlsutil.NewCertificate(
		t, x509.ExtKeyUsageServerAuth,
	)

	downstreamClientCert := tlsutil.NewCertificate(
		t, x509.ExtKeyUsageClientAuth,
	)

	upstreamCertFile, upstreamKeyFile :=
		writeProxyCertificate(
			t, dir,
			"upstream-client",
			upstreamClientCert,
		)

	downstreamCertFile, downstreamKeyFile :=
		writeProxyCertificate(
			t, dir,
			"downstream-server",
			downstreamServerCert,
		)

	upstreamCAFile := writeProxyPEM(
		t, dir,
		"upstream-ca.pem",
		"CERTIFICATE",
		upstreamServerCert.Leaf.Raw,
	)

	downstreamCAFile := writeProxyPEM(
		t, dir,
		"downstream-ca.pem",
		"CERTIFICATE",
		downstreamClientCert.Leaf.Raw,
	)

	upstreamDone := make(chan error, 1)

	server := httptest.NewUnstartedServer(
		http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				upstreamDone <- handleSecureProxyUpstream(
					ctx, w, r,
				)
			},
		),
	)

	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{
			upstreamServerCert,
		},

		ClientAuth: tls.RequireAndVerifyClientCert,

		ClientCAs: tlsutil.TrustPool(
			upstreamClientCert,
		),
	}

	server.StartTLS()
	defer server.Close()

	path := writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: secure-proxy-integration
seed: 42

proxy:
  type: websocket

  upstream:
    url: %q
    forward_headers:
      - Authorization
    tls:
      ca_file: %q
      cert_file: %q
      key_file: %q

  downstream:
    listen_address: "127.0.0.1:0"
    tls:
      cert_file: %q
      key_file: %q
      client_ca_file: %q
      require_client_cert: true

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1.0
`,
		"wss"+strings.TrimPrefix(server.URL, "https"),
		upstreamCAFile,
		upstreamCertFile,
		upstreamKeyFile,
		downstreamCertFile,
		downstreamKeyFile,
		downstreamCAFile,
	))

	reportPath := filepath.Join(
		t.TempDir(),
		"report.json",
	)

	var stdout bytes.Buffer
	diagnostics := newProxyDiagnostics()

	done := make(chan error, 1)

	go func() {
		done <- runCLI(
			ctx,
			[]string{
				"run", path,
				"--report", reportPath,
			},
			&stdout,
			diagnostics,
		)
	}()

	endpoint := waitProxyListening(
		t, ctx, diagnostics, done,
	)

	if !strings.HasPrefix(endpoint, "wss://") {
		t.Fatal("downstream TLS was not enabled")
	}

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			RootCAs: tlsutil.TrustPool(
				downstreamServerCert,
			),

			Certificates: []tls.Certificate{
				downstreamClientCert,
			},
		},
	}

	defer transport.CloseIdleConnections()

	client, _, err := ws.Dial(
		ctx,
		endpoint,
		&ws.DialOptions{
			HTTPClient: &http.Client{
				Transport: transport,
			},

			HTTPHeader: http.Header{
				"Authorization": {
					"Bearer integration-token",
				},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	if err := client.Write(
		ctx,
		ws.MessageText,
		[]byte("request"),
	); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		kind, payload, err := client.Read(ctx)

		if err != nil {
			t.Fatal(err)
		}

		if kind != ws.MessageText ||
			string(payload) != "response" {
			t.Fatal("unexpected downstream response")
		}
	}

	if _, _, err := client.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("unexpected close: %v", err)
	}

	select {
	case err := <-upstreamDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not finish")
	}

	if err := waitProxyCLI(t, ctx, done); err != nil {
		t.Fatal(err)
	}

	if stdout.Len() != 0 {
		t.Fatal("proxy wrote events to stdout")
	}

	result := readExecutionReport(t, reportPath)

	if result.Status != report.StatusSuccess {
		t.Fatalf("unexpected status: %s", result.Status)
	}

	if result.Mode != "proxy" ||
		result.Stats != nil ||
		result.ProxyStats == nil {
		t.Fatal("unexpected report structure")
	}

	stats := result.ProxyStats

	if !stats.SessionStarted {
		t.Fatal("session was not started")
	}

	requests := stats.DownstreamToUpstream
	responses := stats.UpstreamToDownstream

	if requests.InputEvents != 1 ||
		requests.PublishedEvents != 1 {
		t.Fatalf("unexpected request stats: %+v", requests)
	}

	if responses.InputEvents != 1 ||
		responses.PublishedEvents != 2 {
		t.Fatalf("unexpected response stats: %+v", responses)
	}

	if len(responses.Transformers) != 1 ||
		responses.Transformers[0].AddedEvents != 1 {
		t.Fatal("unexpected duplicate metrics")
	}

	if stats.Termination.Reason != "normal_close" {
		t.Fatal("unexpected termination reason")
	}

	assertProxyListenerReleased(t, endpoint)

}

func handleSecureProxyUpstream(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
) error {
	if r.TLS == nil ||
		len(r.TLS.VerifiedChains) == 0 {
		http.Error(
			w,
			"client certificate required",
			http.StatusUnauthorized,
		)

		return errors.New("missing verified client certificate")
	}

	if r.Header.Get("Authorization") !=
		"Bearer integration-token" {
		http.Error(
			w,
			"authorization required",
			http.StatusUnauthorized,
		)

		return errors.New("authorization was not forwarded")
	}

	conn, err := ws.Accept(w, r, nil)
	if err != nil {
		return err
	}
	defer conn.CloseNow()

	kind, payload, err := conn.Read(ctx)
	if err != nil {
		return err
	}

	if kind != ws.MessageText ||
		string(payload) != "request" {
		return errors.New("unexpected request")
	}

	if err := conn.Write(
		ctx,
		ws.MessageText,
		[]byte("response"),
	); err != nil {
		return err
	}

	return conn.Close(
		ws.StatusNormalClosure,
		"",
	)
}

func TestCLIWebSocketProxyCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()

		for {
			kind, payload, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if err := conn.Write(ctx, kind, payload); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	path := writeScenarioFile(t, fmt.Sprintf(`
version: 1
name: proxy-cancellation
proxy:
  type: websocket
  upstream:
    url: %q
  downstream:
    listen_address: "127.0.0.1:0"
`, "ws"+strings.TrimPrefix(server.URL, "http")))
	reportPath := filepath.Join(t.TempDir(), "report.json")
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	diagnostics := newProxyDiagnostics()
	done := make(chan error, 1)
	go func() {
		done <- runCLI(runCtx, []string{"run", path, "--report", reportPath}, io.Discard, diagnostics)
	}()

	endpoint := waitProxyListening(t, ctx, diagnostics, done)
	client, _, err := ws.Dial(ctx, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseNow()

	const message = "echo before cancellation"
	if err := client.Write(ctx, ws.MessageText, []byte(message)); err != nil {
		t.Fatal(err)
	}
	kind, payload, err := client.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if kind != ws.MessageText || string(payload) != message {
		t.Fatalf("unexpected echo: type %v, payload %q", kind, payload)
	}

	cancelRun()
	if err := waitProxyCLI(t, ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}

	result := readExecutionReport(t, reportPath)
	if result.Status != report.StatusCanceled {
		t.Fatalf("unexpected report status: %s", result.Status)
	}
	if result.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}
	if !result.ProxyStats.SessionStarted {
		t.Fatal("session was not started")
	}
	if reason := result.ProxyStats.Termination.Reason; reason != "canceled" {
		t.Fatalf("unexpected termination reason: %q", reason)
	}
	assertProxyListenerReleased(t, endpoint)
}
