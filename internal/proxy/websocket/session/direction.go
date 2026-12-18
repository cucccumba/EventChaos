package session

import (
	"context"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Direction string

const (
	DownstreamToUpstream Direction = "downstream_to_upstream"
	UpstreamToDownstream Direction = "upstream_to_downstream"
)

type direction struct {
	name Direction

	executor *engine.Engine
	stats    engine.Stats
}

func newDirection(
	name Direction,
	reader *transport.Reader,
	destination *ws.Conn,
	writeTimeout time.Duration,
	pipeline *engine.Pipeline,
	budget *EventBudget,
) *direction {
	source := newDirectionSource(reader, budget)

	sink := newDirectionSink(
		destination,
		writeTimeout,
		budget,
	)

	executor := engine.New(
		source,
		pipeline,
		sink,
	)

	return &direction{
		name:     name,
		executor: executor,
	}
}

func (d *direction) run(
	ctx context.Context,
) error {
	defer func() {
		d.executor = nil
	}()

	stats, err := d.executor.Run(ctx)

	d.stats = stats

	if err != nil {
		return &DirectionError{
			Direction: d.name,
			Err:       err,
		}
	}

	return nil
}
