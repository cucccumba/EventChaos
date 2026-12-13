package scenarios_test

import (
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/cucccumba/eventchaos/internal/scenario"
)

func TestWebSocketExampleScenarios(t *testing.T) {
	t.Setenv("WS_URL", "wss://localhost/events")
	t.Setenv("WS_TOKEN", "example-token")
	t.Setenv("WS_SERVER_CERT", "server.crt")
	t.Setenv("WS_SERVER_KEY", "server.key")
	t.Setenv("TEST_UPSTREAM_URL", "ws://localhost:8080/events")
	t.Setenv("TEST_DOWNSTREAM_ADDRESS", "127.0.0.1:8081")
	for _, name := range []string{
		"WS_CA_FILE", "WS_CERT_FILE", "WS_KEY_FILE", "CHAOS_SEED", "EVENTS_PATH",
		"MAX_EVENT_SIZE", "DUPLICATE_PROBABILITY", "DROP_PROBABILITY", "REORDER_WINDOW",
	} {
		t.Setenv(name, "")
	}

	found := false
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		ext := filepath.Ext(path)
		if entry.IsDir() || (ext != ".yaml" && ext != ".yml") {
			return nil
		}

		found = true
		t.Run(filepath.ToSlash(path), func(t *testing.T) {
			definition, err := scenario.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := definition.Validate(); err != nil {
				t.Fatal(err)
			}
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("no example scenarios found")
	}
}
