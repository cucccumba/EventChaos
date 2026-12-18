package session

import (
	"context"
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestDirectionsUseIndependentEngines(t *testing.T) {
	first := newDirection(
		DownstreamToUpstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
		nil,
	)

	second := newDirection(
		UpstreamToDownstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
		nil,
	)

	if first.executor == second.executor {
		t.Fatal("directions share the same Engine")
	}
}

func TestDirectionResultIncludesSourceDiscardsAfterRun(t *testing.T) {
	d := newDirection(DownstreamToUpstream, nil, nil, time.Second, engine.NewPipeline(), NewEventBudget(0, 0))
	d.source.discarded = transport.BufferStats{Events: 1, Bytes: 7}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_ = d.run(ctx)

	buffered := transport.BufferStats{Events: 2, Bytes: 10}
	want := transport.BufferStats{Events: 3, Bytes: 17}
	for range 2 {
		if got := d.result(buffered).Discarded; got != want {
			t.Fatalf("discarded = %+v, want %+v", got, want)
		}
	}
}
