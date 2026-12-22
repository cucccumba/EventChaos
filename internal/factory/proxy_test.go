package factory

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/scenario"
	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
)

func validProxyConfig(
	t *testing.T,
) scenario.WebSocketProxyConfig {
	t.Helper()

	const data = `
version: 1
name: factory-proxy-test
seed: 123

proxy:
  type: websocket

  upstream:
    url: ws://localhost:9090/events

  downstream:
    listen_address: "127.0.0.1:0"
    path: /test-events

  downstream_to_upstream:
    transforms:
      - type: drop
        probability: 0.1

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 0.5
`

	definition, err := scenario.Decode(
		strings.NewReader(data),
	)
	if err != nil {
		t.Fatal(err)
	}

	validated, err := definition.Validate()
	if err != nil {
		t.Fatal(err)
	}

	cfg, ok := validated.Proxy.(scenario.WebSocketProxyConfig)
	if !ok {
		t.Fatal("unexpected proxy configuration type")
	}

	return cfg
}

func TestBuildWebSocketProxy(t *testing.T) {
	cfg := validProxyConfig(t)

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		123,
	)
	if err != nil {
		t.Fatal(err)
	}

	if proxy == nil {
		t.Fatal("expected initialized proxy")
	}

	if cleanup == nil {
		t.Fatal("expected cleanup function")
	}

	t.Cleanup(func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup failed: %v", err)
		}
	})

	if !strings.HasPrefix(proxy.URL(), "ws://") {
		t.Fatal("unexpected proxy scheme")
	}

	if !strings.HasSuffix(proxy.URL(), "/test-events") {
		t.Fatal("unexpected proxy path")
	}

	_, port, err := net.SplitHostPort(
		proxy.Addr().String(),
	)
	if err != nil {
		t.Fatal(err)
	}

	if port == "0" {
		t.Fatal("listener port was not allocated")
	}
}

func TestBuildProxyCanceledContext(t *testing.T) {
	cfg := validProxyConfig(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	proxy, cleanup, err := BuildProxy(
		ctx,
		cfg,
		42,
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}

	if proxy != nil || cleanup != nil {
		t.Fatal("proxy was initialized after cancellation")
	}
}

func TestBuildProxyNilConfig(t *testing.T) {
	proxy, cleanup, err := BuildProxy(
		t.Context(),
		nil,
		42,
	)

	if err == nil {
		t.Fatal("expected unsupported config error")
	}

	if proxy != nil || cleanup != nil {
		t.Fatal("unexpected initialized resources")
	}
}

func TestBuildProxyInvalidTransformer(t *testing.T) {
	cfg := validProxyConfig(t)

	cfg.UpstreamToDownstream.Transforms =
		[]scenario.TransformerStepConfig{{Transformer: scenario.DuplicateConfig{
			Probability: 2,
		}}}

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		42,
	)

	if err == nil {
		t.Fatal("expected transformer initialization error")
	}

	if proxy != nil || cleanup != nil {
		t.Fatal("unexpected initialized resources")
	}

	if !strings.Contains(
		err.Error(),
		"upstream_to_downstream",
	) {
		t.Fatalf("missing direction context: %v", err)
	}
}

func TestBuildProxyCleanup(t *testing.T) {
	cfg := validProxyConfig(t)

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		42,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	address := proxy.Addr().String()

	if err := cleanup(); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen(
		"tcp",
		address,
	)
	if err != nil {
		t.Fatalf(
			"proxy listener was not released: %v",
			err,
		)
	}
	defer listener.Close()

	if err := cleanup(); err != nil {
		t.Fatalf(
			"repeated cleanup failed: %v",
			err,
		)
	}
}

func TestBuildProxyMissingUpstreamCA(t *testing.T) {
	cfg := validProxyConfig(t)

	cfg.Upstream.URL =
		"wss://localhost:9090/events"

	cfg.Upstream.TLS = &tlsconfig.Config{
		CAFile: filepath.Join(
			t.TempDir(),
			"missing-ca.crt",
		),
	}

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		42,
	)

	if err == nil {
		t.Fatal("expected TLS initialization error")
	}

	if proxy != nil || cleanup != nil {
		t.Fatal("unexpected initialized resources")
	}

	if !strings.Contains(
		err.Error(),
		"build upstream TLS configuration",
	) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestBuildProxyMissingDownstreamCertificate(
	t *testing.T,
) {
	cfg := validProxyConfig(t)

	dir := t.TempDir()

	cfg.Downstream.TLS = &tlsconfig.ServerConfig{
		CertFile: filepath.Join(dir, "missing.crt"),
		KeyFile:  filepath.Join(dir, "missing.key"),
	}

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		42,
	)

	if err == nil {
		t.Fatal("expected TLS initialization error")
	}

	if proxy != nil || cleanup != nil {
		t.Fatal("unexpected initialized resources")
	}

	if !strings.Contains(
		err.Error(),
		"build downstream TLS configuration",
	) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestBuildProxyWithUpstreamInsecureTLS(
	t *testing.T,
) {
	cfg := validProxyConfig(t)

	cfg.Upstream.URL =
		"wss://localhost:9090/events"

	cfg.Upstream.TLS = &tlsconfig.Config{
		InsecureSkipVerify: true,
	}

	proxy, cleanup, err := BuildProxy(
		t.Context(),
		cfg,
		42,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()

	if !strings.HasPrefix(proxy.URL(), "ws://") {
		t.Fatal("upstream TLS affected downstream scheme")
	}
}

func TestBuildWebSocketProxyOptions(t *testing.T) {
	cfg := validProxyConfig(t)
	cfg.Upstream.Headers = map[string]string{"x-test": "value"}
	cfg.Upstream.ForwardHeaders = []string{"X-Request-ID"}
	cfg.Downstream.OriginPatterns = []string{"*.example.org"}
	cfg.Downstream.Subprotocols = []string{"mqtt"}

	options, err := buildWebSocketProxyOptions(cfg, 123)
	if err != nil {
		t.Fatal(err)
	}
	if err := options.Validate(); err != nil {
		t.Fatal(err)
	}
	if options.Seed != 123 || options.DrainTimeout != cfg.DrainTimeout ||
		options.DownstreamToUpstream.PipelineStepFactory == nil ||
		options.UpstreamToDownstream.PipelineStepFactory == nil {
		t.Fatal("missing proxy settings")
	}
	cfg.Upstream.Headers["x-test"] = "changed"
	cfg.Upstream.ForwardHeaders[0] = "changed"
	cfg.Downstream.OriginPatterns[0] = "changed"
	cfg.Downstream.Subprotocols[0] = "changed"
	if options.Upstream.Headers.Get("X-Test") != "value" ||
		options.Upstream.ForwardHeaders[0] != "X-Request-ID" ||
		options.Downstream.OriginPatterns[0] != "*.example.org" ||
		options.Downstream.Subprotocols[0] != "mqtt" {
		t.Fatal("runtime options must retain independent copies of scenario settings")
	}
}
