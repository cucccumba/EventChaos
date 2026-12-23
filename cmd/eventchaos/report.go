package main

import (
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/runner"
)

func printReport(
	writer io.Writer,
	result runner.Result,
) error {
	if result.Mode == runner.ModeProxy {
		return printProxyReport(
			writer,
			result,
		)
	}

	return printStreamingReport(
		writer,
		result,
	)
}

func printStreamingReport(
	writer io.Writer,
	result runner.Result,
) error {
	stats := result.Stats

	_, err := fmt.Fprintf(
		writer,
		"Scenario: %s\n"+
			"Seed: %d\n"+
			"Input: %d\n"+
			"Published: %d\n"+
			"Duration: %s\n",
		result.ScenarioName,
		result.Seed,
		stats.InputEvents,
		stats.PublishedEvents,
		stats.Duration,
	)
	if err != nil {
		return err
	}

	return printTransformerStats(
		writer,
		stats.Transformers,
	)
}

func printTransformerStats(
	writer io.Writer,
	transformers []engine.TransformerStats,
) error {
	for index, transformer := range transformers {
		_, err := fmt.Fprintf(
			writer,
			"[%d] %s: input=%d, output=%d, "+
				"added=%d, removed=%d, "+
				"buffered=%d, reordered=%d, delayed=%d, "+
				"apply_errors=%d, flush_errors=%d, "+
				"conditional=%t, matched=%d, skipped=%d\n",
			index,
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
			transformer.Conditional,
			transformer.MatchedEvents,
			transformer.SkippedEvents,
		)
		if err != nil {
			return err
		}
	}

	return nil
}
