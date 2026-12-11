package scenario

import (
	"strings"
	"testing"
)

func mapLookup(values map[string]string) EnvLookup {
	return func(key string) (string, bool) {
		value, exists := values[key]
		return value, exists
	}
}

func TestExpandEnv(t *testing.T) {
	lookup := mapLookup(map[string]string{
		"HOST":   "localhost",
		"PORT":   "8080",
		"TOKEN":  "abc123",
		"EMPTY":  "",
		"ESCAPE": "${HOST}",
	})

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{
			name:  "plain string",
			input: "hello",
			want:  "hello",
		},
		{
			name:  "existing variable",
			input: "${HOST}",
			want:  "localhost",
		},
		{
			name:  "multiple variables",
			input: "${HOST}:${PORT}",
			want:  "localhost:8080",
		},
		{
			name:  "embedded variable",
			input: "Bearer ${TOKEN}",
			want:  "Bearer abc123",
		},
		{
			name:  "missing with fallback",
			input: "${MISSING:-default}",
			want:  "default",
		},
		{
			name:  "empty with fallback",
			input: "${EMPTY:-default}",
			want:  "default",
		},
		{
			name:  "empty without fallback",
			input: "${EMPTY}",
			want:  "",
		},
		{
			name:  "existing overrides fallback",
			input: "${HOST:-remote}",
			want:  "localhost",
		},
		{
			name:  "empty fallback",
			input: "${MISSING:-}",
			want:  "",
		},
		{
			name:  "escaped expression",
			input: "$${HOST}",
			want:  "${HOST}",
		},
		{
			name:  "escaped dollar",
			input: "$$",
			want:  "$",
		},
		{
			name:  "literal dollar",
			input: "$100",
			want:  "$100",
		},
		{
			name:  "nonrecursive expansion",
			input: "${ESCAPE}",
			want:  "${HOST}",
		},
		{
			name:  "trailing dollar",
			input: "value$",
			want:  "value$",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := expandEnv(tt.input, lookup)
			if err != nil {
				t.Fatal(err)
			}

			if result != tt.want {
				t.Fatalf(
					"expected %q, got %q",
					tt.want,
					result,
				)
			}
		})
	}
}

func TestExpandEnvInvalid(t *testing.T) {
	lookup := mapLookup(nil)

	tests := []struct {
		input   string
		wantErr string
	}{
		{
			input:   "${MISSING}",
			wantErr: "is not set",
		},
		{
			input:   "${HOST",
			wantErr: "unterminated",
		},
		{
			input:   "${}",
			wantErr: "invalid environment variable name",
		},
		{
			input:   "${INVALID-NAME}",
			wantErr: "invalid environment variable name",
		},
		{
			input:   "${123}",
			wantErr: "invalid environment variable name",
		},
		{
			input:   "${HOST-default}",
			wantErr: "invalid environment variable name",
		},
		{
			input:   "${HOST:-${OTHER}}",
			wantErr: "nested environment expressions",
		},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			_, err := expandEnv(tt.input, lookup)

			if err == nil {
				t.Fatal("expected an error")
			}

			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
