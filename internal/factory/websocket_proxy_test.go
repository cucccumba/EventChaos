package factory

import (
	"testing"

	"github.com/cucccumba/eventchaos/internal/scenario"
)

func TestEmptyTransformerFactory(t *testing.T) {
	factory := buildTransformerFactory(nil)

	if factory != nil {
		t.Fatal("empty pipeline must use passthrough")
	}
}

func TestTransformerFactoryCreatesFreshInstances(
	t *testing.T,
) {
	factory := buildTransformerFactory(
		[]scenario.TransformerConfig{
			scenario.DuplicateConfig{
				Probability: 0.5,
			},
			scenario.ReorderConfig{
				Window: 4,
			},
		},
	)

	first, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	second, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != 2 || len(second) != 2 {
		t.Fatal("unexpected transformer count")
	}

	for i := range first {
		if first[i] == second[i] {
			t.Fatalf(
				"transformer %d instance is shared",
				i,
			)
		}
	}
}

func TestTransformerFactoryCopiesConfigs(
	t *testing.T,
) {
	configs := []scenario.TransformerConfig{
		scenario.DuplicateConfig{
			Probability: 0.5,
		},
	}

	factory := buildTransformerFactory(configs)

	configs[0] = scenario.DropConfig{
		Probability: 0.1,
	}

	transformers, err := factory(42)
	if err != nil {
		t.Fatal(err)
	}

	if len(transformers) != 1 {
		t.Fatal("unexpected transformer count")
	}

	if transformers[0].Name() != "duplicate" {
		t.Fatal("factory configuration was modified")
	}
}
