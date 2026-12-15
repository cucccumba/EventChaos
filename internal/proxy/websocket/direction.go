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

	source engine.Source
	sink   engine.Sink
}

func newDirection(
	name Direction,
	reader *transport.Reader,
	destination *ws.Conn,
	writeTimeout time.Duration,
) *direction {
	return &direction{
		name: name,

		source: newDirectionSource(
			reader,
		),

		sink: newDirectionSink(
			destination,
			writeTimeout,
		),
	}
}

func (d *direction) run(
	ctx context.Context,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		ev, err := d.source.Next(ctx)
		if err != nil {
			return fmt.Errorf(
				"%s: %w",
				d.name,
				err,
			)
		}

		if err := d.sink.Publish(ctx, ev); err != nil {
			return fmt.Errorf(
				"%s: %w",
				d.name,
				err,
			)
		}
	}
}
