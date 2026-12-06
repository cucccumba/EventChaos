package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cucccumba/eventchaos/internal/config"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/sink/stdout"
	"github.com/cucccumba/eventchaos/internal/source/jsonl"
	"github.com/cucccumba/eventchaos/internal/transform/drop"
	"github.com/cucccumba/eventchaos/internal/transform/duplicate"
	"github.com/cucccumba/eventchaos/internal/transform/reorder"
	"github.com/cucccumba/eventchaos/internal/transform/sync_delay"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	file, err := os.Open(cfg.Source.Path)
	if err != nil {
		return fmt.Errorf("open source: %w", err)
	}
	defer file.Close()

	source := jsonl.New(
		file,
		cfg.Source.MaxEventSize,
	)

	sink := stdout.New(os.Stdout)

	transformers, err := buildTransformers(cfg)
	if err != nil {
		return err
	}

	pipeline := engine.NewPipeline(transformers...)

	runner := engine.New(source, pipeline, sink)

	stats, err := runner.Run(ctx)

	fmt.Fprintf(
		os.Stderr,
		"Scenario: %s\n"+
			"Seed: %d\n"+
			"Input: %d\n"+
			"Published: %d\n"+
			"Duration: %s\n",
		cfg.ScenarioName,
		cfg.Seed,
		stats.InputEvents,
		stats.PublishedEvents,
		stats.Duration,
	)

	for _, transformer := range stats.Transformers {
		fmt.Fprintf(
			os.Stderr,
			"%s: input=%d, output=%d, "+
				"added=%d, removed=%d, "+
				"buffered=%d, reordered=%d, delayed=%d, "+
				"apply_errors=%d, flush_errors=%d\n",
			transformer.Name,
			transformer.InputEvents,
			transformer.OutputEvents,
			transformer.AddedEvents,
			transformer.RemovedEvents,
			transformer.BufferedEvents,
			transformer.ReorderedEvents,
			transformer.DelayedEvents,
			transformer.ApplyErrors,
			transformer.FlushErrors,
		)
	}

	return err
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
		transformer, err := reorder.New(
			cfg.Reorder.Window,
			reorderSeed,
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
