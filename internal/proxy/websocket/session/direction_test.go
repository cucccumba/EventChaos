package session

import (
	"testing"
	"time"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestDirectionsUseIndependentEngines(t *testing.T) {
	first := newDirection(
		DownstreamToUpstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
	)

	second := newDirection(
		UpstreamToDownstream,
		nil,
		nil,
		time.Second,
		engine.NewPipeline(),
	)

	if first.executor == second.executor {
		t.Fatal("directions share the same Engine")
	}
}
