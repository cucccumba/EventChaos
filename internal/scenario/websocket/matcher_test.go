package websocket

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestValidateMatcher(t *testing.T) {
	tests := []struct {
		name   string
		params map[string]any
		want   MatcherConfig
	}{
		{"exact", map[string]any{"type": "exact", "expected": "pong"}, ExactMatcherConfig{Expected: []byte("pong")}},
		{"empty exact", map[string]any{"type": "exact", "expected": ""}, ExactMatcherConfig{Expected: []byte("")}},
		{"contains", map[string]any{"type": "contains", "expected": "ready"}, ContainsMatcherConfig{Expected: []byte("ready")}},
		{"regex", map[string]any{"type": "regex", "pattern": "^id-[0-9]+$"}, RegexMatcherConfig{Pattern: "^id-[0-9]+$"}},
		{"json", map[string]any{
			"type": "json",
			"match": []any{
				map[string]any{"path": "event.name", "expected": "ready"},
				map[string]any{"path": "count", "expected": 3},
				map[string]any{"path": "data", "expected": map[string]any{"ids": []any{1, 2}}},
			},
			"reject": []any{
				map[string]any{"path": "failed", "expected": true},
				map[string]any{"path": "event.id", "expected": nil},
			},
		}, JSONMatcherConfig{
			MatchConditions: []JSONConditionConfig{
				{Path: "event.name", Expected: json.RawMessage(`"ready"`)},
				{Path: "count", Expected: json.RawMessage("3")},
				{Path: "data", Expected: json.RawMessage(`{"ids":[1,2]}`)},
			},
			RejectConditions: []JSONConditionConfig{
				{Path: "failed", Expected: json.RawMessage("true")},
				{Path: "event.id", Expected: json.RawMessage("null")},
			},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validateMatcher(tt.params)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestValidateMatcherErrors(t *testing.T) {
	validMatch := []any{map[string]any{"path": "ok", "expected": true}}
	tests := []struct {
		name      string
		params    map[string]any
		wantError string
	}{
		{"unknown type", map[string]any{"type": "other"}, "unsupported response matcher type"},
		{"missing expected", map[string]any{"type": "exact"}, "expected is required"},
		{"empty contains", map[string]any{"type": "contains", "expected": ""}, "contains pattern must not be empty"},
		{"missing pattern", map[string]any{"type": "regex"}, "regex pattern is required"},
		{"invalid regex", map[string]any{"type": "regex", "pattern": "["}, "invalid regex pattern"},
		{"unknown matcher parameter", map[string]any{"type": "exact", "expected": "ok", "extra": true}, "unknown parameters: extra"},
		{"missing match", map[string]any{"type": "json"}, "JSON matcher requires match conditions"},
		{"missing condition expected", map[string]any{"type": "json", "match": []any{map[string]any{"path": "ok"}}}, "match[0]: expected is required"},
		{"invalid path", map[string]any{"type": "json", "match": validMatch, "reject": []any{map[string]any{"path": "event..id", "expected": nil}}}, "reject[0]: invalid JSON condition path"},
		{"invalid JSONPath", map[string]any{"type": "json", "match": []any{map[string]any{"path": "$.events[", "expected": true}}}, "match[0]: invalid JSON condition path"},
		{"unknown condition parameter", map[string]any{"type": "json", "match": []any{map[string]any{"path": "ok", "expected": true, "extra": true}}}, "match[0]: unknown parameters: extra"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validateMatcher(tt.params)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Errorf("got error %v, want error containing %q", err, tt.wantError)
			}
		})
	}
}
