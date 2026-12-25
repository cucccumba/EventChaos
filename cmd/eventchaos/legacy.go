package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"time"

	"github.com/cucccumba/eventchaos/internal/config"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/runner"
	"github.com/cucccumba/eventchaos/internal/sink/stdout"
	"github.com/cucccumba/eventchaos/internal/source/jsonl"
	"github.com/cucccumba/eventchaos/internal/transform/drop"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
)

func runLegacy(
	ctx context.Context,
	output io.Writer,
	diagnostics io.Writer,
) error {
	started := time.Now()
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	transformers, err := buildTransformers(cfg)
	if err != nil {
		return err
	}

	file, err := os.Open(cfg.Source.Path)
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}

	source := jsonl.New(
		file,
		cfg.Source.MaxEventSize,
	)

	sink := stdout.New(output)

	pipeline := engine.NewPipeline(transformers...)

	executor := engine.New(
		source,
		pipeline,
		sink,
	)

	stats, runErr := executor.Run(ctx)
	runErr = errors.Join(runErr, file.Close())

	result := runner.Result{
		ScenarioName:  cfg.ScenarioName,
		Seed:          cfg.Seed,
		TotalDuration: time.Since(started),
		Stats:         stats,
	}

	reportErr := printReport(
		diagnostics,
		result,
		runErr,
	)

	return errors.Join(runErr, reportErr)
}

func buildTransformers(
	cfg *config.Config,
) ([]engine.Transformer, error) {

	rng := rand.New(rand.NewSource(cfg.Seed))

	duplicateSeed := rng.Int63()
	dropSeed := rng.Int63()
	reorderSeed := rng.Int63()
	syncDelaySeed := rng.Int63()

	var transformers []engine.Transformer

	if cfg.Duplicate.Enabled {
		transformer, err := duplicate.New(
			cfg.Duplicate.Probability,
			duplicateSeed,
		)

		if err != nil {
			return nil, err
		}

		transformers = append(transformers, transformer)
	}

	if cfg.Drop.Enabled {
		transformer, err := drop.New(
			cfg.Drop.Probability,
			dropSeed,
		)

		if err != nil {
			return nil, err
		}

		transformers = append(transformers, transformer)
	}

	if cfg.Reorder.Enabled {
		transformer, err := reorder.NewWithFlushTimeout(
			cfg.Reorder.Window,
			reorderSeed,
			cfg.Reorder.FlushTimeout,
		)
		if err != nil {
			return nil, err
		}

		transformers = append(transformers, transformer)
	}

	if cfg.SyncDelay.Enabled {
		transformer, err := sync_delay.New(
			cfg.SyncDelay.Probability,
			time.Duration(cfg.SyncDelay.MinDelay),
			time.Duration(cfg.SyncDelay.MaxDelay),
			syncDelaySeed)
		if err != nil {
			return nil, err
		}

		transformers = append(transformers, transformer)
	}

	return transformers, nil
}
