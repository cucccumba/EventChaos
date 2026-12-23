package matcher

import (
	"reflect"
	"strings"
	"testing"
)

func eventMatcherAtDepth(depth int) (map[string]any, EventMatcherConfig) {
	params := map[string]any{"type": "key", "matcher": map[string]any{"type": "exact", "expected": "k"}}
	var want EventMatcherConfig = KeyMatcherConfig{Matcher: ExactMatcherConfig{Expected: []byte("k")}}
	for level := 1; level < depth; level++ {
		params = map[string]any{"type": "not", "matcher": params}
		want = NotMatcherConfig{Matcher: want}
	}
	return params, want
}

func TestValidateEventMatcher(t *testing.T) {
	payload := map[string]any{"type": "payload", "matcher": map[string]any{"type": "contains", "expected": "ready"}}
	key := map[string]any{"type": "key", "matcher": map[string]any{"type": "exact", "expected": "orders"}}
	id := map[string]any{"type": "id", "matcher": map[string]any{"type": "regex", "pattern": "^id-[0-9]+$"}}
	header := map[string]any{"type": "header", "name": "region", "matcher": map[string]any{"type": "exact", "expected": "eu"}}
	notID := map[string]any{"type": "not", "matcher": id}
	nested := map[string]any{"type": "and", "matchers": []any{
		payload, map[string]any{"type": "or", "matchers": []any{key, notID}},
	}}
	wantPayload := EventPayloadMatcherConfig{Matcher: ContainsMatcherConfig{Expected: []byte("ready")}}
	wantKey := KeyMatcherConfig{Matcher: ExactMatcherConfig{Expected: []byte("orders")}}
	wantID := IDMatcherConfig{Matcher: RegexMatcherConfig{Pattern: "^id-[0-9]+$"}}
	wantNotID := NotMatcherConfig{Matcher: wantID}
	maxDepth, wantMaxDepth := eventMatcherAtDepth(32)

	for _, tt := range []struct {
		name   string
		params map[string]any
		want   EventMatcherConfig
	}{
		{"payload", payload, wantPayload},
		{"key", key, wantKey},
		{"id", id, wantID},
		{"header", header, HeaderMatcherConfig{Name: "region", Matcher: ExactMatcherConfig{Expected: []byte("eu")}}},
		{"and", map[string]any{"type": "and", "matchers": []any{payload, key}}, AndMatcherConfig{Matchers: []EventMatcherConfig{wantPayload, wantKey}}},
		{"or", map[string]any{"type": "or", "matchers": []any{key, id}}, OrMatcherConfig{Matchers: []EventMatcherConfig{wantKey, wantID}}},
		{"not", notID, wantNotID},
		{"nested", nested, AndMatcherConfig{Matchers: []EventMatcherConfig{
			wantPayload, OrMatcherConfig{Matchers: []EventMatcherConfig{wantKey, wantNotID}},
		}}},
		{"maximum depth", maxDepth, wantMaxDepth},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ValidateEventMatcher(tt.params)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %#v, want %#v", got, tt.want)
			}
		})
	}
}

func TestValidateEventMatcherErrors(t *testing.T) {
	exact := map[string]any{"type": "exact", "expected": "ok"}
	key := map[string]any{"type": "key", "matcher": exact}
	tooDeep, _ := eventMatcherAtDepth(33)
	for _, tt := range []struct {
		name      string
		params    map[string]any
		wantError string
	}{
		{"missing type", map[string]any{}, "unsupported event matcher type"},
		{"unknown type", map[string]any{"type": "other"}, `unsupported event matcher type: "other"`},
		{"missing matcher", map[string]any{"type": "payload"}, "matcher is required"},
		{"null matcher", map[string]any{"type": "key", "matcher": nil}, "matcher must be a mapping"},
		{"invalid payload matcher", map[string]any{"type": "payload", "matcher": map[string]any{"type": "regex", "pattern": "["}}, "matcher: invalid regex pattern"},
		{"empty header name", map[string]any{"type": "header", "name": "", "matcher": exact}, "header name must not be empty"},
		{"unknown parameter", map[string]any{"type": "id", "matcher": exact, "extra": true}, "unknown parameters: extra"},
		{"empty and", map[string]any{"type": "and", "matchers": []any{}}, "matchers must not be empty"},
		{"empty or", map[string]any{"type": "or", "matchers": []any{}}, "matchers must not be empty"},
		{"invalid and item", map[string]any{"type": "and", "matchers": []any{key, "invalid"}}, "matchers[1] must be a mapping"},
		{"invalid or child", map[string]any{"type": "or", "matchers": []any{key, map[string]any{"type": "id"}}}, "matchers[1]: matcher is required"},
		{"not without matcher", map[string]any{"type": "not"}, "matcher is required"},
		{"depth exceeded", tooDeep, "maximum matcher depth exceeded"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ValidateEventMatcher(tt.params)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Errorf("got error %v, want error containing %q", err, tt.wantError)
			}
		})
	}
}
