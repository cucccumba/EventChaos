package runner

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	wsproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/scenario"
)

func testProxyScenario() *scenario.Scenario {
	return &scenario.Scenario{
		Version: scenario.CurrentVersion,
		Name:    "proxy-test",

		Proxy: &scenario.ComponentConfig{
			Type: "websocket",
			Params: map[string]any{
				"upstream": map[string]any{
					"url": "ws://127.0.0.1:9090/events",
				},
				"downstream": map[string]any{
					"listen_address": "127.0.0.1:0",
					"accept_timeout": "3s",
				},
			},
		},
	}
}

func TestRunProxyCancellation(t *testing.T) {
	ctx, timeout := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer timeout()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	listening := make(chan string, 1)
	execution := make(chan executionResult, 1)

	go func() {
		result, err := RunWithOptions(
			runCtx,
			testProxyScenario(),
			io.Discard,
			Options{
				OnProxyListening: func(url string) error {
					listening <- url
					return nil
				},
			},
		)

		execution <- executionResult{
			Result: result,
			Err:    err,
		}
	}()

	var endpoint string

	select {
	case endpoint = <-listening:
	case result := <-execution:
		t.Fatalf(
			"runner exited before listening: %v",
			result.Err,
		)
	case <-ctx.Done():
		t.Fatal("proxy listener was not initialized")
	}

	parsed, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}

	if parsed.Scheme != "ws" {
		t.Fatal("unexpected proxy scheme")
	}

	if parsed.Port() == "0" || parsed.Port() == "" {
		t.Fatal("listener port was not allocated")
	}

	cancel()

	executionResult := waitExecution(
		t, ctx, execution,
	)

	if !errors.Is(
		executionResult.Err,
		context.Canceled,
	) {
		t.Fatalf(
			"unexpected error: %v",
			executionResult.Err,
		)
	}

	result := executionResult.Result

	if result.Mode != ModeProxy {
		t.Fatal("unexpected execution mode")
	}

	if result.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}

	if result.ProxyStats.SessionStarted {
		t.Fatal("unexpected active session")
	}

	if result.ProxyStats.Termination.Reason !=
		wsproxy.TerminationCanceled {
		t.Fatal("unexpected termination reason")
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

func TestRunProxyAcceptTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	definition := testProxyScenario()

	downstream := definition.Proxy.Params["downstream"].(map[string]any)

	downstream["accept_timeout"] = "50ms"

	result, err := Run(
		ctx,
		definition,
		io.Discard,
	)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error: %v", err)
	}

	if ctx.Err() != nil {
		t.Fatal("parent context expired")
	}

	if result.Mode != ModeProxy {
		t.Fatal("unexpected execution mode")
	}

	if result.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}

	if result.ProxyStats.SessionStarted {
		t.Fatal("unexpected active session")
	}

	if result.ProxyStats.Termination.Reason !=
		wsproxy.TerminationAcceptTimeout {
		t.Fatal("unexpected termination reason")
	}
}

func TestRunProxyListeningCallbackFailure(t *testing.T) {
	expectedErr := errors.New(
		"diagnostic writer failed",
	)

	var endpoint string

	result, err := RunWithOptions(
		t.Context(),
		testProxyScenario(),
		io.Discard,
		Options{
			OnProxyListening: func(url string) error {
				endpoint = url
				return expectedErr
			},
		},
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Mode != ModeProxy {
		t.Fatal("unexpected execution mode")
	}

	if result.ProxyStats != nil {
		t.Fatal("proxy execution unexpectedly started")
	}

	if endpoint == "" {
		t.Fatal("callback was not called")
	}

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
			"listener was not released: %v",
			err,
		)
	}
	defer listener.Close()
}

func TestRunProxyBuildFailure(t *testing.T) {
	listener, err := net.Listen(
		"tcp",
		"127.0.0.1:0",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	definition := testProxyScenario()

	downstream := definition.Proxy.Params["downstream"].(map[string]any)

	downstream["listen_address"] =
		listener.Addr().String()

	callbackCalled := false

	result, err := RunWithOptions(
		t.Context(),
		definition,
		io.Discard,
		Options{
			OnProxyListening: func(string) error {
				callbackCalled = true
				return nil
			},
		},
	)

	if err == nil ||
		!strings.Contains(err.Error(), "build proxy") {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Mode != ModeProxy {
		t.Fatal("unexpected execution mode")
	}

	if result.ProxyStats != nil {
		t.Fatal("unexpected proxy statistics")
	}

	if callbackCalled {
		t.Fatal("callback invoked after build failure")
	}
}

func TestProxyDurationLimit(t *testing.T) {
	for _, duration := range []time.Duration{time.Nanosecond, 50 * time.Millisecond} {
		definition := testProxyScenario()
		definition.Limits.MaxDuration = &duration
		result, err := Run(t.Context(), definition, io.Discard)
		if err != nil || result.Stats.TerminationReason != engine.MaxDuration {
			t.Fatalf("duration %v: reason = %v, err = %v", duration, result.Stats.TerminationReason, err)
		}
	}
}

func TestProxyDurationLimitWithCleanupFailure(t *testing.T) {
	limit := errors.New("duration limit")
	err := errors.Join(limit, errors.New("close failed"))
	if onlyProxyDurationLimit(err, limit) {
		t.Fatal("cleanup failure suppressed")
	}
}
