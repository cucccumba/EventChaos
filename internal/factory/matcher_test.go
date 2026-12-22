package factory

import (
	"strings"
	"testing"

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
