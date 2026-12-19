package stdout

import (
	"context"
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Sink struct {
	writer io.Writer
}

func New(writer io.Writer) *Sink {
	return &Sink{
		writer: writer,
	}
}

func (s *Sink) Publish(
	ctx context.Context,
	e event.Event,
) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	_, err := fmt.Fprintf(
		s.writer, "%s\n", e.Payload,
	)

	return err
}
