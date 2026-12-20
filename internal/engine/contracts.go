package engine

import (
	"context"
	"time"

	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/metrics"
)

type Source interface {
	Next(ctx context.Context) (event.Event, error)
}

type InterruptibleSource interface {
	Source

	SupportsInterruptibleRead() bool
}

type AdmissionSource interface {
	Source

	TryAdmit() bool
}

type Transformer interface {
	Name() string

	Apply(
		ctx context.Context,
		e event.Event,
	) ([]event.Event, error)

	Flush(
		ctx context.Context,
	) ([]event.Event, error)

	Metrics() metrics.TransformerMetrics
}

type TimedTransformer interface {
	Transformer

	NextFlushAt() (time.Time, bool)

	FlushDue(
		ctx context.Context,
		now time.Time,
	) ([]event.Event, error)
}

type Sink interface {
	Publish(
		ctx context.Context,
		e event.Event,
	) error
}
