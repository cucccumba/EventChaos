package websocket

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func TestValidateResponseMatcher(t *testing.T) {
	condition := func(value bool) []any {
		return []any{map[string]any{"path": "ok", "expected": value}}
	}
	success := matcher.JSONMatcherConfig{Conditions: []matcher.JSONConditionConfig{{Path: "ok", Expected: []byte("true")}}}
	reject := matcher.JSONMatcherConfig{Conditions: []matcher.JSONConditionConfig{{Path: "ok", Expected: []byte("false")}}}
	for _, tc := range []struct {
		name    string
		params  map[string]any
		want    *ResponseMatcherConfig
		wantErr string
	}{
		{"exact", map[string]any{"type": "exact", "expected": "ok"}, &ResponseMatcherConfig{SuccessMatcher: matcher.ExactMatcherConfig{Expected: []byte("ok")}}, ""},
		{"contains", map[string]any{"type": "contains", "expected": "ack"}, &ResponseMatcherConfig{SuccessMatcher: matcher.ContainsMatcherConfig{Expected: []byte("ack")}}, ""},
		{"regex", map[string]any{"type": "regex", "pattern": "^ok$"}, &ResponseMatcherConfig{SuccessMatcher: matcher.RegexMatcherConfig{Pattern: "^ok$"}}, ""},
		{"json", map[string]any{"type": "json", "match": condition(true)}, &ResponseMatcherConfig{SuccessMatcher: success}, ""},
		{"json with reject", map[string]any{"type": "json", "match": condition(true), "reject": condition(false)}, &ResponseMatcherConfig{SuccessMatcher: success, RejectMatcher: reject}, ""},
		{"empty reject", map[string]any{"type": "json", "match": condition(true), "reject": []any{}}, &ResponseMatcherConfig{SuccessMatcher: success}, ""},
		{"only reject", map[string]any{"type": "json", "reject": condition(false)}, nil, "JSON matcher requires match conditions"},
		{"regex with reject", map[string]any{"type": "regex", "pattern": "ok", "reject": condition(false)}, nil, "unknown parameters: reject"},
		{"invalid reject path", map[string]any{"type": "json", "match": condition(true), "reject": []any{map[string]any{"path": "event..id", "expected": nil}}}, nil, "reject[0]: invalid JSON condition path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, err := json.Marshal(tc.params)
			if err != nil {
				t.Fatal(err)
			}
			got, err := validateResponseMatcher(tc.params)
			if after, e := json.Marshal(tc.params); e != nil || string(after) != string(before) {
				t.Errorf("parameters changed from %s to %s (error %v)", before, after, e)
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("response = %#v, want %#v", got, tc.want)
			}
		})
	}
}
