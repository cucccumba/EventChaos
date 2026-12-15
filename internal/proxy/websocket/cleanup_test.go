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
	) ([]engine.Transformer, error) {
		return nil, nil
	}

	options.DownstreamToUpstream.TransformerFactory =
		factory

	options.UpstreamToDownstream.TransformerFactory =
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

	if proxy.options.DownstreamToUpstream.TransformerFactory != nil ||
		proxy.options.UpstreamToDownstream.TransformerFactory != nil {
		t.Fatal("proxy retained transformer factories")
	}

	if options.DownstreamToUpstream.TransformerFactory == nil {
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

	if s.downstream != nil ||
		s.upstream != nil {
		t.Fatal("session retained connections")
	}

	if s.downstreamReader != nil ||
		s.upstreamReader != nil {
		t.Fatal("session retained readers")
	}

	if s.downstreamToUpstream.executor != nil ||
		s.upstreamToDownstream.executor != nil {
		t.Fatal("session retained engines")
	}

	if proxy.runCancel != nil {
		t.Fatal("proxy retained cancellation function")
	}

	// Final statistics must remain available.
	if s.downstreamToUpstream.stats.InputEvents != 1 {
		t.Fatal("final statistics were lost")
	}
}
