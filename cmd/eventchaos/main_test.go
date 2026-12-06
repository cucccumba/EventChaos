package main

import (
	"testing"

	"github.com/cucccumba/eventchaos/internal/config"
)

func TestBuildTransformersOrder(t *testing.T) {
	cfg := &config.Config{
		Seed: 42,
		Duplicate: config.DuplicateConfig{
			Enabled:     true,
			Probability: 0.2,
		},
		Drop: config.DropConfig{
			Enabled:     true,
			Probability: 0.05,
		},
		Reorder: config.ReorderConfig{
			Enabled: true,
			Window:  5,
		},
	}

	transformers, err := buildTransformers(cfg)
	if err != nil {
		t.Fatal(err)
	}

	expected := []string{
		"duplicate",
		"drop",
		"reorder",
	}

	if len(transformers) != len(expected) {
		t.Fatalf(
			"expected %d transformers, got %d",
			len(expected),
			len(transformers),
		)
	}

	for i, transformer := range transformers {
		if transformer.Name() != expected[i] {
			t.Errorf(
				"transformer %d: expected %s, got %s",
				i,
				expected[i],
				transformer.Name(),
			)
		}
	}
}

func TestBuildTransformersDisabled(t *testing.T) {
	cfg := &config.Config{
		Seed: 42,
	}

	transformers, err := buildTransformers(cfg)
	if err != nil {
		t.Fatal(err)
	}

	if len(transformers) != 0 {
		t.Fatalf(
			"expected no transformers, got %d",
			len(transformers),
		)
	}
}

func TestBuildTransformersInvalidReorder(t *testing.T) {
	cfg := &config.Config{
		Seed: 42,
		Reorder: config.ReorderConfig{
			Enabled: true,
			Window:  1,
		},
	}

	_, err := buildTransformers(cfg)

	if err == nil {
		t.Fatal("expected invalid reorder window error")
	}
}
