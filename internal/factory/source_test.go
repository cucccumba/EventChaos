package factory

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/scenario"
)

func TestBuildJSONLSource(t *testing.T) {
	path := filepath.Join(
		t.TempDir(),
		"events.jsonl",
	)

	content := "{\"id\":1}\n{\"id\":2}\n"

	if err := os.WriteFile(
		path,
		[]byte(content),
		0600,
	); err != nil {
		t.Fatal(err)
	}

	source, cleanup, err := BuildSource(
		context.Background(),
		scenario.JSONLSourceConfig{
			Path:         path,
			MaxEventSize: 1024,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if cleanup == nil {
		t.Fatal("expected cleanup function")
	}

	t.Cleanup(func() {
		if err := cleanup(); err != nil {
			t.Error(err)
		}
	})

	ctx := context.Background()

	expected := []string{
		`{"id":1}`,
		`{"id":2}`,
	}

	for _, payload := range expected {
		e, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if string(e.Payload) != payload {
			t.Fatalf(
				"expected %s, got %s",
				payload,
				e.Payload,
			)
		}
	}

	_, err = source.Next(ctx)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestBuildSourceMissingFile(t *testing.T) {
	source, cleanup, err := BuildSource(
		context.Background(),
		scenario.JSONLSourceConfig{
			Path: filepath.Join(
				t.TempDir(),
				"missing.jsonl",
			),
			MaxEventSize: 1024,
		},
	)

	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected error: %v", err)
	}

	if source != nil || cleanup != nil {
		t.Fatal("expected nil source and cleanup")
	}
}

func TestBuildSourceInvalidConfig(t *testing.T) {
	tests := []struct {
		name    string
		config  scenario.SourceConfig
		wantErr string
	}{
		{
			name:    "nil config",
			config:  nil,
			wantErr: "unsupported source config",
		},
		{
			name: "empty path",
			config: scenario.JSONLSourceConfig{
				MaxEventSize: 1024,
			},
			wantErr: "source path is required",
		},
		{
			name: "invalid event size",
			config: scenario.JSONLSourceConfig{
				Path:         "events.jsonl",
				MaxEventSize: -1,
			},
			wantErr: "max event size must be positive",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source, cleanup, err := BuildSource(
				context.Background(),
				tt.config,
			)

			if err == nil {
				t.Fatal("expected an error")
			}

			if !strings.Contains(
				err.Error(),
				tt.wantErr,
			) {
				t.Fatalf("unexpected error: %v", err)
			}

			if source != nil || cleanup != nil {
				t.Fatal("expected nil source and cleanup")
			}
		})
	}
}

func TestBuildSourceCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	cancel()

	source, cleanup, err := BuildSource(
		ctx,
		scenario.JSONLSourceConfig{
			Path:         "events.jsonl",
			MaxEventSize: 1024,
		},
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}

	if source != nil || cleanup != nil {
		t.Fatal("expected nil source and cleanup")
	}
}
