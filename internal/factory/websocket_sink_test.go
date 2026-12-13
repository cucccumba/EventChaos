package factory

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/scenario"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	wsconfig "github.com/cucccumba/eventchaos/internal/scenario/websocket"
	wssink "github.com/cucccumba/eventchaos/internal/sink/websocket"
	"github.com/cucccumba/eventchaos/internal/testutil/tlsutil"
)

func webSocketSinkTestConfig(t *testing.T) scenario.WebSocketSinkConfig {
	t.Helper()
	cfg, err := wsconfig.ValidateSink(map[string]any{"listen_address": "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	return scenario.WebSocketSinkConfig{SinkConfig: cfg}
}

func TestBuildWebSocketSink(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	cfg := webSocketSinkTestConfig(t)

	result, cleanup, err := BuildSink(
		ctx,
		cfg,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	sink, ok := result.(*wssink.Sink)
	if !ok {
		t.Fatalf("unexpected sink type: %T", result)
	}

	conn, _, err := ws.Dial(ctx, sink.URL(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}

	if err := sink.Publish(ctx, event.Event{
		Payload: []byte("test"),
	}); err != nil {
		t.Fatal(err)
	}

	kind, payload, err := conn.Read(ctx)

	if err != nil {
		t.Fatal(err)
	}

	if kind != ws.MessageText ||
		string(payload) != "test" {
		t.Fatalf(
			"unexpected message: %v %q",
			kind, payload,
		)
	}
}

func TestBuildWebSocketSinkTLS(t *testing.T) {
	cert := tlsutil.NewCertificate(t, x509.ExtKeyUsageServerAuth)
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cfg := webSocketSinkTestConfig(t)
	cfg.TLS = &tlsconfig.ServerConfig{
		CertFile: filepath.Join(dir, "cert.pem"),
		KeyFile:  filepath.Join(dir, "key.pem"),
	}
	if err := os.WriteFile(cfg.TLS.CertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Leaf.Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.TLS.KeyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, cleanup, err := BuildSink(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	addr := result.(*wssink.Sink).Addr()
	dialer := tls.Dialer{Config: &tls.Config{RootCAs: tlsutil.TrustPool(cert)}}
	conn, err := dialer.DialContext(ctx, "tcp", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
}

func TestBuildWebSocketSinkInvalidTLS(t *testing.T) {
	dir := t.TempDir()
	cfg := webSocketSinkTestConfig(t)
	cfg.TLS = &tlsconfig.ServerConfig{
		CertFile: filepath.Join(dir, "missing-cert.pem"),
		KeyFile:  filepath.Join(dir, "missing-key.pem"),
	}
	result, cleanup, err := BuildSink(t.Context(), cfg, nil)
	if cleanup != nil {
		defer cleanup()
	}
	if !errors.Is(err, os.ErrNotExist) || result != nil || cleanup != nil {
		t.Fatalf("expected missing TLS file error and no sink or cleanup, got sink %T, cleanup present %t, error %v", result, cleanup != nil, err)
	}
}

func TestBuildWebSocketSinkCleanup(t *testing.T) {
	result, cleanup, err := BuildSink(t.Context(), webSocketSinkTestConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := result.(*wssink.Sink).Addr()
	if err := cleanup(); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", addr.String())
	if err != nil {
		t.Fatalf("reuse listener address after cleanup: %v", err)
	}
	defer listener.Close()
}

func TestBuildWebSocketSinkDoesNotWait(t *testing.T) {
	cfg := webSocketSinkTestConfig(t)
	cfg.AcceptTimeout = time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, cleanup, err := BuildSink(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if err := ctx.Err(); err != nil {
		t.Fatalf("building sink without a client exceeded deadline: %v", err)
	}
}

func TestWebSocketSinkDefaultsConsistency(t *testing.T) {
	cfg, err := wsconfig.ValidateSink(nil)
	if err != nil {
		t.Fatal(err)
	}

	defaults := wssink.DefaultOptions()

	messageType, err := buildDefaultMessageType(
		cfg.DefaultMessageType,
	)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.ListenAddress != defaults.ListenAddress ||
		cfg.Path != defaults.Path ||
		cfg.AcceptTimeout != defaults.AcceptTimeout ||
		cfg.WriteTimeout != defaults.WriteTimeout ||
		cfg.ReadHeaderTimeout != defaults.ReadHeaderTimeout ||
		cfg.MaxIncomingMessageSize != defaults.MaxIncomingMessageSize ||
		messageType != defaults.DefaultMessageType {
		t.Fatal(
			"scenario defaults differ from runtime defaults",
		)
	}
}
