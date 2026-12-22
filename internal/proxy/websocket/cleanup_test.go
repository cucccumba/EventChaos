package websocket

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestProxyReleasesResourcesBeforeRun(
	t *testing.T,
) {
	options := validOptions()

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	factory := func(
		seed int64,
	) ([]engine.PipelineStep, error) {
		return nil, nil
	}

	options.DownstreamToUpstream.PipelineStepFactory =
		factory

	options.UpstreamToDownstream.PipelineStepFactory =
		factory

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	if proxy.downstreamToUpstreamPipeline == nil ||
		proxy.upstreamToDownstreamPipeline == nil {
		t.Fatal("pipelines were not initialized")
	}

	if proxy.options.DownstreamToUpstream.PipelineStepFactory != nil ||
		proxy.options.UpstreamToDownstream.PipelineStepFactory != nil {
		t.Fatal("proxy retained pipeline step factories")
	}

	if options.DownstreamToUpstream.PipelineStepFactory == nil {
		t.Fatal("original options were modified")
	}

	if err := proxy.Close(); err != nil {
		t.Fatal(err)
	}

	if proxy.downstreamToUpstreamPipeline != nil ||
		proxy.upstreamToDownstreamPipeline != nil {
		t.Fatal("closed proxy retained pipelines")
	}

	if proxy.runCancel != nil {
		t.Fatal("closed proxy retained cancellation function")
	}
}

func TestProxyReleasesSessionResources(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, _, _, done :=
		newActiveProxy(t, ctx)

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf(
				"unexpected run error: %v",
				err,
			)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not terminate")
	}

	proxy.mu.Lock()
	s := proxy.session
	proxy.mu.Unlock()

	if s == nil {
		t.Fatal("session was not created")
	}

	if proxy.runCancel != nil {
		t.Fatal("proxy retained cancellation function")
	}

	// Final statistics must remain available.
	if s.Result().DownstreamToUpstream.Stats.InputEvents != 1 {
		t.Fatal("final statistics were lost")
	}
}
