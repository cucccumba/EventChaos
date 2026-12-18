package factory

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	"github.com/cucccumba/eventchaos/internal/source/jsonl"
)

func BuildSource(
	ctx context.Context,
	cfg scenario.SourceConfig,
) (engine.Source, CleanupFunc, error) {
	if ctx.Err() != nil {
		return nil, nil, context.Cause(ctx)
	}

	switch c := cfg.(type) {
	case scenario.JSONLSourceConfig:
		return buildJSONLSource(c)

	case scenario.WebSocketSourceConfig:
		return buildWebSocketSource(ctx, c)

	default:
		return nil, nil, fmt.Errorf(
			"unsupported source config: %T",
			cfg,
		)
	}
}

func buildJSONLSource(
	cfg scenario.JSONLSourceConfig,
) (engine.Source, CleanupFunc, error) {
	if strings.TrimSpace(cfg.Path) == "" {
		return nil, nil, fmt.Errorf(
			"source path is required",
		)
	}

	if cfg.MaxEventSize <= 0 {
		return nil, nil, fmt.Errorf(
			"max event size must be positive",
		)
	}

	file, err := os.Open(cfg.Path)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"open JSONL source %q: %w",
			cfg.Path,
			err,
		)
	}

	source := jsonl.New(
		file,
		cfg.MaxEventSize,
	)

	return source, file.Close, nil
}
