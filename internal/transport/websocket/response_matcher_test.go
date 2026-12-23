package websocket

import (
	"testing"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/matcher"
)

func exactResponse(s string) PayloadMatcherAdapter {
	return PayloadMatcherAdapter{Matcher: matcher.ExactMatcher{Expected: []byte(s)}}
}

type unexpectedPayloadMatcher struct{ t *testing.T }

func (unexpectedPayloadMatcher) Validate() error { return nil }
func (m unexpectedPayloadMatcher) Match([]byte) bool {
	m.t.Fatal("binary payload reached a text-only matcher")
	return false
}

func TestPayloadMatcherAdapter(t *testing.T) {
	for _, tc := range []struct {
		adapter PayloadMatcherAdapter
		want    string
	}{
		{PayloadMatcherAdapter{}, "must not be nil"},
		{PayloadMatcherAdapter{Matcher: matcher.ContainsMatcher{}}, "must not be empty"},
		{exactResponse("ok"), ""},
	} {
		checkErrorContains(t, tc.adapter.Validate(), tc.want)
	}

	for _, tc := range []struct {
		name     string
		kind     ws.MessageType
		textOnly bool
		payload  string
		want     bool
	}{
		{"text", ws.MessageText, true, "ok", true},
		{"unmatched", ws.MessageText, true, "other", false},
		{"binary", ws.MessageBinary, false, "ok", true},
		{"ignore binary", ws.MessageBinary, true, "ok", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := exactResponse("ok")
			a.TextOnly = tc.textOnly
			if tc.textOnly && tc.kind == ws.MessageBinary {
				a.Matcher = unexpectedPayloadMatcher{t}
			}
			got, err := a.Match(tc.kind, []byte(tc.payload))
			if err != nil || got != tc.want {
				t.Fatalf("Match = %t, %v, want %t", got, err, tc.want)
			}
		})
	}
}
