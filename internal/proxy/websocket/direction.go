package websocket

import (
	"context"
	"fmt"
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
) *direction {
	source := newDirectionSource(reader)

	sink := newDirectionSink(
		destination,
		writeTimeout,
	)

	pipeline := engine.NewPipeline()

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
	stats, err := d.executor.Run(ctx)

	d.stats = stats

	if err != nil {
		return fmt.Errorf(
			"%s: %w",
			d.name,
			err,
		)
	}

	return nil
}
