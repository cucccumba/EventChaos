package matcher

import (
	"testing"

	"github.com/cucccumba/eventchaos/internal/event"
)

type countingMatcher struct {
	result bool
	calls  int
}

func (*countingMatcher) Validate() error { return nil }

func (m *countingMatcher) Match(event.Event) bool {
	m.calls++
	return m.result
}

func TestLogicalMatcherTruthTables(t *testing.T) {
	for _, tc := range []struct {
		name    string
		a, b    bool
		and, or bool
	}{
		{"false false", false, false, false, false},
		{"false true", false, true, false, true},
		{"true false", true, false, false, true},
		{"true true", true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			children := []EventMatcher{&countingMatcher{result: tc.a}, &countingMatcher{result: tc.b}}
			if got := (AndMatcher{Matchers: children}).Match(event.Event{}); got != tc.and {
				t.Errorf("AND = %t, want %t", got, tc.and)
			}
			if got := (OrMatcher{Matchers: children}).Match(event.Event{}); got != tc.or {
				t.Errorf("OR = %t, want %t", got, tc.or)
			}
		})
	}

	for _, input := range []bool{false, true} {
		child := &countingMatcher{result: input}
		m := NotMatcher{Matcher: child}
		if got := m.Match(event.Event{}); got != !input || child.calls != 1 {
			t.Errorf("NOT(%t) = %t, calls = %d, want %t and 1 call", input, got, child.calls, !input)
		}
	}
}

func TestLogicalMatcherValidation(t *testing.T) {
	invalid := KeyMatcher{Matcher: ContainsMatcher{}}
	no := &countingMatcher{result: false}
	yes := &countingMatcher{result: true}
	for _, tc := range []struct {
		name string
		m    EventMatcher
	}{
		{"AND/nil list", AndMatcher{}},
		{"OR/nil list", OrMatcher{}},
		{"AND/empty list", AndMatcher{Matchers: []EventMatcher{}}},
		{"OR/empty list", OrMatcher{Matchers: []EventMatcher{}}},
		{"AND/nil child", AndMatcher{Matchers: []EventMatcher{no, nil}}},
		{"OR/nil child", OrMatcher{Matchers: []EventMatcher{yes, nil}}},
		{"NOT/nil child", NotMatcher{}},
		{"AND/invalid child", AndMatcher{Matchers: []EventMatcher{no, invalid}}},
		{"OR/invalid child", OrMatcher{Matchers: []EventMatcher{yes, invalid}}},
		{"NOT/invalid child", NotMatcher{Matcher: invalid}},
		{"nested", NotMatcher{Matcher: OrMatcher{Matchers: []EventMatcher{yes, AndMatcher{}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.m.Validate(); err == nil {
				t.Error("Validate accepted invalid configuration")
			}
		})
	}
}

func TestLogicalMatcherShortCircuit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		and       bool
		results   [3]bool
		wantCalls [3]int
		want      bool
	}{
		{"AND/first false", true, [3]bool{false, true, true}, [3]int{1, 0, 0}, false},
		{"AND/second false", true, [3]bool{true, false, true}, [3]int{1, 1, 0}, false},
		{"AND/all true", true, [3]bool{true, true, true}, [3]int{1, 1, 1}, true},
		{"OR/first true", false, [3]bool{true, false, false}, [3]int{1, 0, 0}, true},
		{"OR/second true", false, [3]bool{false, true, false}, [3]int{1, 1, 0}, true},
		{"OR/all false", false, [3]bool{false, false, false}, [3]int{1, 1, 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var counters [3]countingMatcher
			var children []EventMatcher
			for i, result := range tc.results {
				counters[i].result = result
				children = append(children, &counters[i])
			}
			var m EventMatcher = OrMatcher{Matchers: children}
			if tc.and {
				m = AndMatcher{Matchers: children}
			}
			if got := m.Match(event.Event{}); got != tc.want {
				t.Errorf("Match = %t, want %t", got, tc.want)
			}
			for i, want := range tc.wantCalls {
				if got := counters[i].calls; got != want {
					t.Errorf("child %d: Match called %d times, want %d", i, got, want)
				}
			}
		})
	}
}

func TestNestedEventMatchers(t *testing.T) {
	// Accept billing events with either a priority key or a non-draft payload.
	m := AndMatcher{Matchers: []EventMatcher{
		HeaderMatcher{Name: "source", Matcher: ExactMatcher{Expected: []byte("billing")}},
		OrMatcher{Matchers: []EventMatcher{
			KeyMatcher{Matcher: ExactMatcher{Expected: []byte("priority")}},
			NotMatcher{Matcher: EventPayloadMatcher{Matcher: ContainsMatcher{Expected: []byte("draft")}}},
		}},
	}}
	if err := m.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source, key, payload string
		want                 bool
	}{
		{"billing", "priority", "invoice draft", true},
		{"billing", "priority", "invoice sent", true},
		{"billing", "normal", "invoice draft", false},
		{"billing", "normal", "invoice sent", true},
		{"shipping", "priority", "invoice draft", false},
		{"shipping", "priority", "invoice sent", false},
		{"shipping", "normal", "invoice draft", false},
		{"shipping", "normal", "invoice sent", false},
	} {
		t.Run(tc.source+"/"+tc.key+"/"+tc.payload, func(t *testing.T) {
			ev := event.Event{
				Headers: map[string][]byte{"source": []byte(tc.source)},
				Key:     []byte(tc.key),
				Payload: []byte(tc.payload),
			}
			if got := m.Match(ev); got != tc.want {
				t.Errorf("Match = %t, want %t", got, tc.want)
			}
		})
	}
}
