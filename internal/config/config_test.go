package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestLoad(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, key := range []string{
		"SCENARIO_NAME", "SEED", "SOURCE_TYPE", "SOURCE_PATH", "SOURCE_MAX_EVENT_SIZE",
		"SINK_TYPE", "DUPLICATE_ENABLED", "DUPLICATE_PROBABILITY", "DROP_ENABLED", "DROP_PROBABILITY",
		"REORDER_ENABLED", "REORDER_WINDOW", "REORDER_FLUSH_TIMEOUT",
		"SYNC_DELAY_ENABLED", "SYNC_DELAY_PROBABILITY", "SYNC_DELAY_MIN", "SYNC_DELAY_MAX",
	} {
		key = "EVENTCHAOS_" + key
		t.Setenv(key, "") // Restore the original environment when the test finishes.
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}

	defaults := Config{
		ScenarioName: "default",
		Seed:         42,
		Source:       SourceConfig{Type: "jsonl", Path: "examples/events.jsonl", MaxEventSize: 16 * 1024 * 1024},
		Sink:         SinkConfig{Type: "stdout"},
		Duplicate:    DuplicateConfig{Enabled: true, Probability: 0.2},
		Drop:         DropConfig{Enabled: true, Probability: 0.05},
		Reorder:      ReorderConfig{Enabled: true, Window: 5},
		SyncDelay:    SyncDelayConfig{Enabled: true, Probability: 0.5, MinDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond},
	}
	checkConfig := func(t *testing.T, want Config) {
		t.Helper()
		got, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || *got != want {
			t.Fatalf("Load() = %+v, want %+v", got, want)
		}
	}

	t.Run("defaults", func(t *testing.T) {
		checkConfig(t, defaults)
	})

	t.Run("dotenv and environment overrides", func(t *testing.T) {
		t.Chdir(t.TempDir())
		t.Setenv("EVENTCHAOS_SCENARIO_NAME", "replay")
		t.Setenv("EVENTCHAOS_SEED", "4294967296")
		t.Setenv("EVENTCHAOS_SOURCE_MAX_EVENT_SIZE", "1024")
		t.Setenv("EVENTCHAOS_DUPLICATE_ENABLED", "false")
		t.Setenv("EVENTCHAOS_DUPLICATE_PROBABILITY", "1")
		t.Setenv("EVENTCHAOS_DROP_ENABLED", "false")
		t.Setenv("EVENTCHAOS_DROP_PROBABILITY", "0")
		t.Setenv("EVENTCHAOS_REORDER_ENABLED", "false")
		t.Setenv("EVENTCHAOS_REORDER_WINDOW", "2")
		t.Setenv("EVENTCHAOS_REORDER_FLUSH_TIMEOUT", "2s")
		t.Setenv("EVENTCHAOS_SYNC_DELAY_ENABLED", "false")
		t.Setenv("EVENTCHAOS_SYNC_DELAY_PROBABILITY", "0.25")
		t.Setenv("EVENTCHAOS_SYNC_DELAY_MIN", "0")
		t.Setenv("EVENTCHAOS_SYNC_DELAY_MAX", "50ms")
		if err := os.WriteFile(".env", []byte("EVENTCHAOS_SOURCE_PATH=input.jsonl\nEVENTCHAOS_SEED=10\n"), 0600); err != nil {
			t.Fatal(err)
		}
		checkConfig(t, Config{
			ScenarioName: "replay",
			Seed:         4294967296,
			Source:       SourceConfig{Type: "jsonl", Path: "input.jsonl", MaxEventSize: 1024},
			Sink:         SinkConfig{Type: "stdout"},
			Duplicate:    DuplicateConfig{Probability: 1},
			Reorder:      ReorderConfig{Enabled: false, Window: 2, FlushTimeout: 2 * time.Second},
			SyncDelay:    SyncDelayConfig{Enabled: false, Probability: 0.25, MinDelay: 0, MaxDelay: 50 * time.Millisecond},
		})
	})

	for _, tc := range []struct{ key, value, wantError string }{
		{"SEED", "invalid", "invalid EVENTCHAOS_SEED"},
		{"SOURCE_MAX_EVENT_SIZE", "1.5", "invalid EVENTCHAOS_SOURCE_MAX_EVENT_SIZE"},
		{"DUPLICATE_ENABLED", "invalid", "invalid EVENTCHAOS_DUPLICATE_ENABLED"},
		{"DROP_ENABLED", "invalid", "invalid EVENTCHAOS_DROP_ENABLED"},
		{"REORDER_ENABLED", "invalid", "invalid EVENTCHAOS_REORDER_ENABLED"},
		{"SYNC_DELAY_ENABLED", "invalid", "invalid EVENTCHAOS_SYNC_DELAY_ENABLED"},
		{"SYNC_DELAY_PROBABILITY", "invalid", "invalid EVENTCHAOS_SYNC_DELAY_PROBABILITY"},
		{"SYNC_DELAY_PROBABILITY", "1.01", "sync_delay probability must be between 0 and 1"},
		{"SYNC_DELAY_MIN", "1.5", "missing unit in duration"},
		{"SYNC_DELAY_MAX", "1.5", "missing unit in duration"},
		{"SYNC_DELAY_MIN", "-1ms", "sync_delay minimum duration must not be negative"},
		{"SYNC_DELAY_MAX", "-1ms", "sync_delay maximum duration must not be negative"},
		{"SYNC_DELAY_MIN", "501ms", "sync_delay Min Duration cannot"},
		{"REORDER_WINDOW", "1.5", "invalid EVENTCHAOS_REORDER_WINDOW"},
		{"REORDER_WINDOW", "0", "reorder window must be at least 2"},
		{"REORDER_WINDOW", "-1", "reorder window must be at least 2"},
		{"REORDER_FLUSH_TIMEOUT", "-1s", "reorder flush timeout must not be negative"},
		{"DUPLICATE_PROBABILITY", "invalid", "invalid EVENTCHAOS_DUPLICATE_PROBABILITY"},
		{"DROP_PROBABILITY", "invalid", "invalid EVENTCHAOS_DROP_PROBABILITY"},
		{"SOURCE_TYPE", "unknown", "unsupported source type"},
		{"SOURCE_PATH", "", "source path is required"},
		{"SOURCE_MAX_EVENT_SIZE", "0", "source max event size must be positive"},
		{"SINK_TYPE", "unknown", "unsupported sink type"},
		{"DUPLICATE_PROBABILITY", "-0.01", "duplicate probability must be between 0 and 1"},
		{"DROP_PROBABILITY", "1.01", "drop probability must be between 0 and 1"},
		{"DROP_PROBABILITY", "NaN", "drop probability must be between 0 and 1"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv("EVENTCHAOS_"+tc.key, tc.value)
			got, err := Load()
			if got != nil || err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("Load() = (%+v, %v), want nil config and error containing %q", got, err, tc.wantError)
			}
		})
	}

	t.Run("malformed dotenv", func(t *testing.T) {
		t.Chdir(t.TempDir())
		if err := os.WriteFile(".env", []byte("invalid line\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := Load(); got != nil || err == nil || !strings.Contains(err.Error(), "load .env") {
			t.Fatalf("Load() = (%+v, %v), want nil config and .env load error", got, err)
		}
	})
}
