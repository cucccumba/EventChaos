package factory

import (
	"strings"
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
	config "github.com/cucccumba/eventchaos/internal/scenario/matcher"
)

func TestBuildPayloadMatcher(t *testing.T) {
	exact, contains := []byte("ready"), []byte("ack")
	conditions := []config.JSONConditionConfig{{Path: "$.items[0].ok", Expected: []byte("true")}}
	for _, tc := range []struct {
		name        string
		cfg         config.PayloadMatcherConfig
		match, miss string
		mutate      func()
	}{
		{"exact", config.ExactMatcherConfig{Expected: exact}, "ready", "already", func() { exact[0]++ }},
		{"contains", config.ContainsMatcherConfig{Expected: contains}, "acknowledged", "ready", func() { contains[0]++ }},
		{"regex", config.RegexMatcherConfig{Pattern: "^id-[0-9]+$"}, "id-42", "id-x", nil},
		{"json", config.JSONMatcherConfig{Conditions: conditions}, `{"items":[{"ok":true}]}`, `{"items":[{"ok":"true"}]}`, func() {
			conditions[0].Expected[0]++
			conditions[0].Path = "other"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := BuildPayloadMatcher(tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if tc.mutate != nil {
				tc.mutate()
			}
			if !m.Match([]byte(tc.match)) {
				t.Errorf("expected match for %q", tc.match)
			}
			if m.Match([]byte(tc.miss)) {
				t.Errorf("unexpected match for %q", tc.miss)
			}
		})
	}
}

func TestBuildEventMatcher(t *testing.T) {
	id := config.IDMatcherConfig{Matcher: config.RegexMatcherConfig{Pattern: "^id-[0-9]+$"}}
	key := config.KeyMatcherConfig{Matcher: config.ExactMatcherConfig{Expected: []byte("orders")}}
	payload := config.EventPayloadMatcherConfig{Matcher: config.ContainsMatcherConfig{Expected: []byte("ready")}}
	header := config.HeaderMatcherConfig{Name: "region", Matcher: config.ExactMatcherConfig{Expected: []byte("eu")}}
	either := config.OrMatcherConfig{Matchers: []config.EventMatcherConfig{id, key}}
	notHeader := config.NotMatcherConfig{Matcher: header}
	nested := config.AndMatcherConfig{Matchers: []config.EventMatcherConfig{either, notHeader}}

	events := []event.Event{
		{ID: "id-1", Payload: []byte("ready now")},
		{Key: []byte("orders"), Headers: map[string][]byte{"other": []byte("eu")}},
		{ID: "id-2", Key: []byte("orders"), Headers: map[string][]byte{"region": []byte("eu")}},
		{ID: "other", Key: []byte("other"), Payload: []byte("pending")},
	}
	for _, tt := range []struct {
		name string
		cfg  config.EventMatcherConfig
		want [4]bool
	}{
		{"id", id, [4]bool{true, false, true, false}},
		{"key", key, [4]bool{false, true, true, false}},
		{"payload", payload, [4]bool{true, false, false, false}},
		{"header", header, [4]bool{false, false, true, false}},
		{"and", config.AndMatcherConfig{Matchers: []config.EventMatcherConfig{id, key}}, [4]bool{false, false, true, false}},
		{"or", either, [4]bool{true, true, true, false}},
		{"not", notHeader, [4]bool{true, true, false, true}},
		{"nested", nested, [4]bool{true, true, false, false}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m, err := BuildEventMatcher(tt.cfg)
			if err != nil {
				t.Fatal(err)
			}
			for i, ev := range events {
				if got := m.Match(ev); got != tt.want[i] {
					t.Errorf("Match(%+v) = %t, want %t", ev, got, tt.want[i])
				}
			}
		})
	}
}

func TestBuildEventMatcherInvalid(t *testing.T) {
	valid := config.KeyMatcherConfig{Matcher: config.ExactMatcherConfig{Expected: []byte("orders")}}
	invalid := config.IDMatcherConfig{Matcher: config.RegexMatcherConfig{Pattern: "["}}
	for _, tt := range []struct {
		name string
		cfg  config.EventMatcherConfig
		want string
	}{
		{"nil", nil, "no matcher config"},
		{"empty and", config.AndMatcherConfig{}, "No matchers"},
		{"empty or", config.OrMatcherConfig{}, "No matchers"},
		{"and child", config.AndMatcherConfig{Matchers: []config.EventMatcherConfig{valid, nil}}, "matchers[1]: no matcher config"},
		{"or child", config.OrMatcherConfig{Matchers: []config.EventMatcherConfig{invalid}}, "matchers[0]: matcher: invalid regex"},
		{"not child", config.NotMatcherConfig{}, "matcher: no matcher config"},
		{"missing payload matcher", config.EventPayloadMatcherConfig{}, "matcher: unsupported payload matcher"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m, err := BuildEventMatcher(tt.cfg)
			if m != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got (%v, %v), want nil and error containing %q", m, err, tt.want)
			}
		})
	}
}

func TestBuildEventMatcherDepth(t *testing.T) {
	var cfg config.EventMatcherConfig = config.IDMatcherConfig{
		Matcher: config.ExactMatcherConfig{Expected: []byte("id")},
	}
	for depth := 1; depth < 32; depth++ {
		cfg = config.NotMatcherConfig{Matcher: cfg}
	}
	if _, err := BuildEventMatcher(cfg); err != nil {
		t.Fatalf("depth 32: %v", err)
	}
	tooDeep := config.OrMatcherConfig{Matchers: []config.EventMatcherConfig{cfg}}
	if m, err := BuildEventMatcher(tooDeep); m != nil || err == nil || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("depth 33: got (%T, %v), want nil and depth error", m, err)
	}
}

func TestBuildPayloadMatcherInvalid(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  config.PayloadMatcherConfig
		want string
	}{
		{"nil", nil, "unsupported payload matcher config"},
		{"empty contains", config.ContainsMatcherConfig{}, "contains pattern must not be empty"},
		{"invalid regex", config.RegexMatcherConfig{Pattern: "["}, "invalid regex pattern"},
		{"empty conditions", config.JSONMatcherConfig{}, "JSON matcher requires conditions"},
		{"invalid path", config.JSONMatcherConfig{Conditions: []config.JSONConditionConfig{{Path: "$.items[", Expected: []byte("true")}}}, "invalid JSON condition path"},
		{"invalid expected", config.JSONMatcherConfig{Conditions: []config.JSONConditionConfig{{Path: "ok", Expected: []byte("{")}}}, "invalid expected JSON value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildPayloadMatcher(tc.cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}
