package session

import (
	"context"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/proxy"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Direction = proxy.Direction

const (
	DownstreamToUpstream = proxy.DownstreamToUpstream
	UpstreamToDownstream = proxy.UpstreamToDownstream
)

type direction struct {
	name Direction
	done chan struct{}

	executor  *engine.Engine
	source    *directionSource
	discarded transport.BufferStats
	stats     engine.Stats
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
		name,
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
		done:     make(chan struct{}),
		name:     name,
		executor: executor,
		source:   source,
	}
}

func (d *direction) run(
	ctx context.Context,
) error {
	defer func() {
		d.discarded = d.source.discarded
		d.source = nil
		d.executor = nil
	}()

	stats, err := d.executor.Run(ctx)

	d.stats = stats

	if err == nil && d.source.normalClose != nil {
		err = &OperationError{
			Operation: OperationRead,
			Err:       d.source.normalClose,
		}
	}

	if err != nil {
		return &DirectionError{
			Direction: d.name,
			Err:       err,
		}
	}

	return nil
}
