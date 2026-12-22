package matcher

import (
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
)

func TestEventMatchers(t *testing.T) {
	ev := event.Event{
		ID:      "order-42",
		Key:     []byte{0x00, 0xff},
		Payload: []byte("payment received"),
		Headers: map[string][]byte{
			"source": []byte("billing"),
			"target": []byte("orders"),
		},
	}
	for _, tc := range []struct {
		name    string
		matcher EventMatcher
		change  func(*event.Event)
	}{
		{"ID", IDMatcher{Matcher: ExactMatcher{Expected: []byte("order-42")}},
			func(e *event.Event) { e.ID = "order-43" }},
		{"key", KeyMatcher{Matcher: ExactMatcher{Expected: []byte{0x00, 0xff}}},
			func(e *event.Event) { e.Key = []byte{0x00, 0xfe} }},
		{"payload", EventPayloadMatcher{Matcher: ContainsMatcher{Expected: []byte("received")}},
			func(e *event.Event) { e.Payload = []byte("payment pending") }},
		{"header", HeaderMatcher{Name: "source", Matcher: ExactMatcher{Expected: []byte("billing")}},
			func(e *event.Event) { e.Headers["source"] = []byte("shipping") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.matcher.Validate(); err != nil {
				t.Fatal(err)
			}
			if !tc.matcher.Match(ev) {
				t.Error("expected original event to match")
			}
			changed := ev.Clone()
			tc.change(&changed)
			if tc.matcher.Match(changed) {
				t.Error("matched after the selected field changed")
			}
		})
	}
}

func TestEventMatcherValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		matcher EventMatcher
	}{
		{"ID/nil matcher", IDMatcher{}},
		{"key/nil matcher", KeyMatcher{}},
		{"payload/nil matcher", EventPayloadMatcher{}},
		{"header/nil matcher", HeaderMatcher{Name: "source"}},
		{"header/empty name", HeaderMatcher{Matcher: ExactMatcher{}}},
		{"ID/invalid matcher", IDMatcher{Matcher: ContainsMatcher{}}},
		{"key/invalid matcher", KeyMatcher{Matcher: ContainsMatcher{}}},
		{"payload/invalid matcher", EventPayloadMatcher{Matcher: ContainsMatcher{}}},
		{"header/invalid matcher", HeaderMatcher{Name: "source", Matcher: ContainsMatcher{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.matcher.Validate(); err == nil {
				t.Error("Validate accepted invalid configuration")
			}
		})
	}
}

func TestEventMatcherEmptyValues(t *testing.T) {
	empty := ExactMatcher{Expected: []byte{}}
	for _, m := range []EventMatcher{
		IDMatcher{Matcher: empty},
		KeyMatcher{Matcher: empty},
		EventPayloadMatcher{Matcher: empty},
	} {
		if !m.Match(event.Event{}) {
			t.Errorf("%T did not match an empty value", m)
		}
	}
}

func TestHeaderMatcherPresence(t *testing.T) {
	m := HeaderMatcher{Name: "source", Matcher: ExactMatcher{Expected: []byte{}}}
	for _, tc := range []struct {
		name    string
		headers map[string][]byte
		want    bool
	}{
		{"nil headers", nil, false},
		{"missing", map[string][]byte{"other": {}}, false},
		{"different case", map[string][]byte{"Source": {}}, false},
		{"nil value", map[string][]byte{"source": nil}, true},
		{"empty value", map[string][]byte{"source": {}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := m.Match(event.Event{Headers: tc.headers}); got != tc.want {
				t.Errorf("Match = %v, want %v", got, tc.want)
			}
		})
	}
}
