package websocket

import (
	"context"
	"fmt"
	"time"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type Direction string

const (
	DownstreamToUpstream Direction = "downstream_to_upstream"
	UpstreamToDownstream Direction = "upstream_to_downstream"
)

type direction struct {
	name Direction

	reader      *transport.Reader
	destination *ws.Conn

	writeTimeout time.Duration
}

func newDirection(
	name Direction,
	reader *transport.Reader,
	destination *ws.Conn,
	writeTimeout time.Duration,
) *direction {
	return &direction{
		name:         name,
		reader:       reader,
		destination:  destination,
		writeTimeout: writeTimeout,
	}
}

func (d *direction) run(
	ctx context.Context,
) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		ev, err := d.reader.Next(ctx)
		if err != nil {
			return fmt.Errorf(
				"%s: read message: %w",
				d.name,
				err,
			)
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		messageType, payload, err := transport.FromEvent(
			ev,
			0,
		)
		if err != nil {
			return fmt.Errorf(
				"%s: convert message: %w",
				d.name,
				err,
			)
		}

		if err := d.write(
			ctx,
			messageType,
			payload,
		); err != nil {
			return fmt.Errorf(
				"%s: write message: %w",
				d.name,
				err,
			)
		}
	}
}

func (d *direction) write(
	ctx context.Context,
	messageType ws.MessageType,
	payload []byte,
) error {
	writeCtx, cancel := context.WithTimeout(
		ctx,
		d.writeTimeout,
	)
	defer cancel()

	if err := d.destination.Write(
		writeCtx,
		messageType,
		payload,
	); err != nil {
		if writeCtx.Err() != nil {
			return writeCtx.Err()
		}

		return err
	}

	return nil
}
