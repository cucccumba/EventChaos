package main

import (
	"fmt"
	"io"

	wsproxy "github.com/cucccumba/eventchaos/internal/proxy/websocket"
	"github.com/cucccumba/eventchaos/internal/runner"
)

func printProxyReport(
	writer io.Writer,
	result runner.Result,
) error {
	_, err := fmt.Fprintf(
		writer,
		"Scenario: %s\n"+
			"Mode: proxy\n"+
			"Seed: %d\n",
		result.ScenarioName,
		result.Seed,
	)
	if err != nil {
		return err
	}

	if result.ProxyStats == nil {
		_, err := fmt.Fprintln(
			writer,
			"Proxy statistics unavailable",
		)

		return err
	}

	stats := result.ProxyStats

	_, err = fmt.Fprintf(
		writer,
		"Input: %d\n"+
			"Published: %d\n"+
			"Duration: %s\n"+
			"Session started: %t\n"+
			"Session duration: %s\n",
		stats.TotalInputEvents(),
		stats.TotalPublishedEvents(),
		stats.Duration,
		stats.SessionStarted,
		stats.SessionDuration,
	)
	if err != nil {
		return err
	}

	if err := printDirectionStats(
		writer,
		"Downstream -> Upstream",
		stats.DownstreamToUpstream,
	); err != nil {
		return err
	}

	if err := printDirectionStats(
		writer,
		"Upstream -> Downstream",
		stats.UpstreamToDownstream,
	); err != nil {
		return err
	}

	return printTermination(
		writer,
		stats.Termination,
	)
}

func printDirectionStats(
	writer io.Writer,
	name string,
	direction wsproxy.DirectionStats,
) error {
	_, err := fmt.Fprintf(
		writer,
		"\n%s:\n"+
			"Seed: %d\n"+
			"Input: %d\n"+
			"Published: %d\n"+
			"Duration: %s\n"+
			"Discarded read events: %d\n"+
			"Discarded read bytes: %d\n",
		name,
		direction.Seed,
		direction.Stats.InputEvents,
		direction.Stats.PublishedEvents,
		direction.Stats.Duration,
		direction.DiscardedReadEvents,
		direction.DiscardedReadBytes,
	)
	if err != nil {
		return err
	}

	return printTransformerStats(
		writer,
		direction.Stats.Transformers,
	)
}

func printTermination(
	writer io.Writer,
	termination wsproxy.SessionTermination,
) error {
	if _, err := fmt.Fprintln(
		writer,
		"\nTermination:",
	); err != nil {
		return err
	}

	fields := []struct {
		name  string
		value string
	}{
		{"Phase", string(termination.Phase)},
		{"Reason", string(termination.Reason)},
		{"Direction", string(termination.Direction)},
		{"Endpoint", string(termination.Endpoint)},
		{"Operation", string(termination.Operation)},
	}

	for _, field := range fields {
		if field.value == "" {
			continue
		}

		if _, err := fmt.Fprintf(
			writer,
			"%s: %s\n",
			field.name,
			field.value,
		); err != nil {
			return err
		}
	}

	if termination.CloseCode > 0 {
		_, err := fmt.Fprintf(
			writer,
			"Close code: %d\n",
			termination.CloseCode,
		)

		return err
	}

	return nil
}
