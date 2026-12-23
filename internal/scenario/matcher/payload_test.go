package matcher

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestValidatePayloadMatcher(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]any
		want   PayloadMatcherConfig
	}{
		{"exact", map[string]any{"type": "exact", "expected": "pong"}, ExactMatcherConfig{Expected: []byte("pong")}},
		{"empty exact", map[string]any{"type": "exact", "expected": ""}, ExactMatcherConfig{Expected: []byte("")}},
		{"contains", map[string]any{"type": "contains", "expected": "ready"}, ContainsMatcherConfig{Expected: []byte("ready")}},
		{"regex", map[string]any{"type": "regex", "pattern": "^id-[0-9]+$"}, RegexMatcherConfig{Pattern: "^id-[0-9]+$"}},
		{"json", map[string]any{
			"type": "json",
			"match": []any{
				map[string]any{"path": "event.name", "expected": "ready"},
				map[string]any{"path": "$.items[0].count", "expected": 3},
				map[string]any{"path": "data", "expected": map[string]any{"ids": []any{1, 2}}},
				map[string]any{"path": "ids", "expected": []any{1, "2"}},
				map[string]any{"path": "failed", "expected": true},
				map[string]any{"path": "event.id", "expected": nil},
			},
		}, JSONMatcherConfig{
			Conditions: []JSONConditionConfig{
				{Path: "event.name", Expected: json.RawMessage(`"ready"`)},
				{Path: "$.items[0].count", Expected: json.RawMessage("3")},
				{Path: "data", Expected: json.RawMessage(`{"ids":[1,2]}`)},
				{Path: "ids", Expected: json.RawMessage(`[1,"2"]`)},
				{Path: "failed", Expected: json.RawMessage("true")},
				{Path: "event.id", Expected: json.RawMessage("null")},
			},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidatePayloadMatcher(tt.params)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestValidatePayloadMatcherErrors(t *testing.T) {
	validMatch := []any{map[string]any{"path": "ok", "expected": true}}
	tests := []struct {
		name      string
		params    map[string]any
		wantError string
	}{
		{"missing type", map[string]any{}, "unsupported payload matcher type"},
		{"missing contains expected", map[string]any{"type": "contains"}, "expected is required"},
		{"unknown type", map[string]any{"type": "other"}, "unsupported payload matcher type"},
		{"missing expected", map[string]any{"type": "exact"}, "expected is required"},
		{"empty contains", map[string]any{"type": "contains", "expected": ""}, "contains pattern must not be empty"},
		{"missing pattern", map[string]any{"type": "regex"}, "regex pattern is required"},
		{"invalid regex", map[string]any{"type": "regex", "pattern": "["}, "invalid regex pattern"},
		{"unknown matcher parameter", map[string]any{"type": "exact", "expected": "ok", "extra": true}, "unknown parameters: extra"},
		{"missing match", map[string]any{"type": "json"}, "JSON matcher requires match conditions"},
		{"missing condition expected", map[string]any{"type": "json", "match": []any{map[string]any{"path": "ok"}}}, "match[0]: expected is required"},
		{"empty match", map[string]any{"type": "json", "match": []any{}}, "JSON matcher requires match conditions"},
		{"reject", map[string]any{"type": "json", "match": validMatch, "reject": validMatch}, "unknown parameters: reject"},
		{"missing path", map[string]any{"type": "json", "match": []any{map[string]any{"expected": true}}}, "match[0]: invalid JSON condition path"},
		{"invalid JSONPath", map[string]any{"type": "json", "match": []any{map[string]any{"path": "$.events[", "expected": true}}}, "match[0]: invalid JSON condition path"},
		{"unknown condition parameter", map[string]any{"type": "json", "match": []any{map[string]any{"path": "ok", "expected": true, "extra": true}}}, "match[0]: unknown parameters: extra"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ValidatePayloadMatcher(tt.params)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Errorf("got error %v, want error containing %q", err, tt.wantError)
			}
		})
	}
}
