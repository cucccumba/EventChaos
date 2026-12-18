package factory

import (
	"context"
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	"github.com/cucccumba/eventchaos/internal/sink/stdout"
)

func BuildSink(
	ctx context.Context,
	cfg scenario.SinkConfig,
	writer io.Writer,
) (engine.Sink, CleanupFunc, error) {
	if ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}

	switch c := cfg.(type) {
	case scenario.StdoutSinkConfig:
		return buildStdoutSink(c, writer)

	case scenario.WebSocketSinkConfig:
		return buildWebSocketSink(ctx, c)

	default:
		return nil, nil, fmt.Errorf(
			"unsupported sink config: %T",
			cfg,
		)
	}
}

func buildStdoutSink(
	_ scenario.StdoutSinkConfig,
	writer io.Writer,
) (engine.Sink, CleanupFunc, error) {
	if writer == nil {
		return nil, nil, fmt.Errorf(
			"stdout writer is required",
		)
	}

	return stdout.New(writer), noopCleanup, nil
}
