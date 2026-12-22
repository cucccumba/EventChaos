package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestProxyCloseCancelsRunContext(t *testing.T) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	ctx, cancel := context.WithCancelCause(
		t.Context(),
	)
	defer cancel(nil)

	if err := proxy.markStarted(cancel); err != nil {
		t.Fatal(err)
	}

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	if !errors.Is(
		context.Cause(ctx),
		ErrProxyClosed,
	) {
		t.Fatalf(
			"unexpected cause: %v",
			context.Cause(ctx),
		)
	}
}

func TestProxyClosePreservesExistingCause(
	t *testing.T,
) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	ctx, cancel := context.WithCancelCause(
		t.Context(),
	)
	defer cancel(nil)

	if err := proxy.markStarted(cancel); err != nil {
		t.Fatal(err)
	}

	expectedErr := errors.New(
		"initial transformer failure",
	)

	cancel(expectedErr)

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	if context.Cause(ctx) != expectedErr {
		t.Fatalf(
			"initial cause was replaced: %v",
			context.Cause(ctx),
		)
	}
}

func TestProxyCloseBeforeRun(t *testing.T) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = proxy.Run(t.Context(), 0, 0)

	if !errors.Is(err, ErrProxyClosed) {
		t.Fatalf(
			"expected ErrProxyClosed, got %v",
			err,
		)
	}
}

func TestProxyExternalCloseTermination(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, _, _, done :=
		newActiveProxy(t, ctx)

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrProxyClosed) {
			t.Fatalf(
				"unexpected run error: %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}

	proxy.mu.Lock()
	s := proxy.session
	proxy.mu.Unlock()

	if s == nil {
		t.Fatal("session was not created")
	}

	termination := s.Result().Termination

	if termination.Reason != TerminationProxyClosed {
		t.Fatalf(
			"unexpected termination: %+v",
			termination,
		)
	}

	if termination.Direction != "" ||
		termination.Endpoint != "" ||
		termination.Operation != "" {
		t.Fatal(
			"external close must not be attributed to an endpoint",
		)
	}

	if termination.Err != ErrProxyClosed {
		t.Fatalf(
			"unexpected primary cause: %v",
			termination.Err,
		)
	}
}

func TestProxyParentCancellationTermination(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	client, peer, done :=
		newChaosProxy(t, ctx, nil)

	payload := []byte("request")

	writeMessage(
		t, ctx, client,
		ws.MessageText, payload,
	)

	assertMessage(
		t, ctx, peer,
		ws.MessageText, payload,
	)

	stats := stopChaosProxy(
		t, cancel, done,
	)

	if stats.Termination.Reason !=
		TerminationCanceled {
		t.Fatalf(
			"unexpected termination: %+v",
			stats.Termination,
		)
	}

	if stats.Termination.Direction != "" {
		t.Fatal(
			"parent cancellation must not have a direction",
		)
	}

	if !errors.Is(
		stats.Termination.Err,
		context.Canceled,
	) {
		t.Fatal("parent cancellation cause was lost")
	}
}

func TestProxyTransformerFailureTermination(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	expectedErr := errors.New(
		"transformer failure",
	)

	_, peer, done := newChaosProxy(
		t,
		ctx,
		func(o *Options) {
			o.UpstreamToDownstream.PipelineStepFactory =
				func(seed int64) ([]engine.PipelineStep, error) {
					return []engine.PipelineStep{{Transformer: &failingTransformer{
						err: expectedErr,
					}}}, nil
				}
		},
	)

	writeMessage(
		t, ctx, peer,
		ws.MessageText,
		[]byte("fail"),
	)

	select {
	case result := <-done:
		if !errors.Is(result.err, expectedErr) {
			t.Fatalf(
				"unexpected run error: %v",
				result.err,
			)
		}

		termination := result.stats.Termination

		if termination.Reason !=
			TerminationTransformerFailure {
			t.Fatalf(
				"unexpected termination: %+v",
				termination,
			)
		}

		if termination.Direction !=
			UpstreamToDownstream {
			t.Fatal("unexpected direction")
		}

		if termination.Operation !=
			OperationTransform {
			t.Fatal("unexpected operation")
		}

		if !errors.Is(
			termination.Err,
			expectedErr,
		) {
			t.Fatal("original transformer error was lost")
		}

		if errors.Is(result.err, ErrProxyClosed) {
			t.Fatal(
				"cleanup replaced or polluted the primary cause",
			)
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}
}
