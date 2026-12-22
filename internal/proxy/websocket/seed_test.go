package websocket

import (
	"math"
	"testing"

	"github.com/cucccumba/eventchaos/internal/engine"
)

func TestDirectionalSeedDeterministic(t *testing.T) {
	for _, direction := range []Direction{
		DownstreamToUpstream,
		UpstreamToDownstream,
	} {
		t.Run(string(direction), func(t *testing.T) {
			first := deriveDirectionalSeed(
				42,
				direction,
			)

			for i := 0; i < 100; i++ {
				actual := deriveDirectionalSeed(
					42,
					direction,
				)

				if actual != first {
					t.Fatalf(
						"seed = %d, want %d",
						actual,
						first,
					)
				}
			}
		})
	}
}

func TestDirectionalSeedsDiffer(t *testing.T) {
	seeds := []int64{
		0,
		1,
		-1,
		42,
		-42,
		math.MaxInt64,
		math.MinInt64,
	}

	for _, seed := range seeds {
		downstream := deriveDirectionalSeed(
			seed,
			DownstreamToUpstream,
		)

		upstream := deriveDirectionalSeed(
			seed,
			UpstreamToDownstream,
		)

		if downstream == upstream {
			t.Errorf(
				"directional seeds are equal for seed %d",
				seed,
			)
		}
	}
}

func TestDirectionalSeedChangesWithScenarioSeed(
	t *testing.T,
) {
	for _, direction := range []Direction{
		DownstreamToUpstream,
		UpstreamToDownstream,
	} {
		first := deriveDirectionalSeed(
			42,
			direction,
		)

		second := deriveDirectionalSeed(
			43,
			direction,
		)

		if first == second {
			t.Errorf(
				"seed did not change for %s",
				direction,
			)
		}
	}
}

func TestProxyPassesDirectionalSeeds(t *testing.T) {
	var downstreamSeed int64
	var upstreamSeed int64

	downstreamCalls := 0
	upstreamCalls := 0

	options := validOptions()
	options.Seed = 42

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.DownstreamToUpstream.PipelineStepFactory =
		func(seed int64) ([]engine.PipelineStep, error) {
			downstreamSeed = seed
			downstreamCalls++

			return nil, nil
		}

	options.UpstreamToDownstream.PipelineStepFactory =
		func(seed int64) ([]engine.PipelineStep, error) {
			upstreamSeed = seed
			upstreamCalls++

			return nil, nil
		}

	proxy, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	if downstreamCalls != 1 || upstreamCalls != 1 {
		t.Fatal("expected one factory call per direction")
	}

	expectedDownstream := deriveDirectionalSeed(
		options.Seed,
		DownstreamToUpstream,
	)

	expectedUpstream := deriveDirectionalSeed(
		options.Seed,
		UpstreamToDownstream,
	)

	if downstreamSeed != expectedDownstream {
		t.Errorf(
			"downstream seed = %d, want %d",
			downstreamSeed,
			expectedDownstream,
		)
	}

	if upstreamSeed != expectedUpstream {
		t.Errorf(
			"upstream seed = %d, want %d",
			upstreamSeed,
			expectedUpstream,
		)
	}

	if downstreamSeed == upstreamSeed {
		t.Fatal("directions received identical seeds")
	}
}

func TestDirectionalSeedIndependentOfOtherPipeline(
	t *testing.T,
) {
	var capturedSeed int64

	options := validOptions()
	options.Seed = 42

	options.Downstream.ListenAddress =
		"127.0.0.1:0"

	options.UpstreamToDownstream.PipelineStepFactory =
		func(seed int64) ([]engine.PipelineStep, error) {
			capturedSeed = seed

			return nil, nil
		}

	first, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	firstSeed := capturedSeed

	options.DownstreamToUpstream.PipelineStepFactory =
		func(seed int64) ([]engine.PipelineStep, error) {
			return nil, nil
		}

	second, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	if capturedSeed != firstSeed {
		t.Fatalf(
			"upstream seed changed: %d -> %d",
			firstSeed,
			capturedSeed,
		)
	}
}
