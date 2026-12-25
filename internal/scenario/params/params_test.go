package params

import (
	"math"
	"testing"
)

func TestUint64Param(t *testing.T) {
	tests := []struct {
		name         string
		raw          map[string]any
		defaultValue uint64
		want         uint64
		wantErr      bool
	}{
		{"missing uses default", map[string]any{}, 42, 42, false},
		{"explicit zero overrides default", map[string]any{"count": 0}, 42, 0, false},
		{"int", map[string]any{"count": int(10)}, 0, 10, false},
		{"int64", map[string]any{"count": int64(20)}, 0, 20, false},
		{"uint64", map[string]any{"count": uint64(30)}, 0, 30, false},
		{"uint", map[string]any{"count": uint(40)}, 0, 40, false},
		{"max uint64", map[string]any{"count": uint64(math.MaxUint64)}, 0, math.MaxUint64, false},
		{"negative int", map[string]any{"count": -1}, 0, 0, true},
		{"negative int64", map[string]any{"count": int64(-1)}, 0, 0, true},
		{"fraction", map[string]any{"count": 1.5}, 0, 0, true},
		{"string", map[string]any{"count": "10"}, 0, 0, true},
		{"boolean", map[string]any{"count": true}, 0, 0, true},
		{"explicit nil", map[string]any{"count": nil}, 0, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Uint64Param(tt.raw, "count", tt.defaultValue)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Uint64Param error = %v, wantErr %t", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("Uint64Param = %d, want %d", got, tt.want)
			}
		})
	}
}
