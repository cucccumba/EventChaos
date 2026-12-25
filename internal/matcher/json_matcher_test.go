package matcher

import (
	"strings"
	"testing"
)

func TestJSONPaths(t *testing.T) {
	const payload = `{
		"status":"ready", "response":{"status":200}, "event-id":9007199254740993,
		"events":[{"type":"first"},{"type":"second","active":false},{"active":true},{"active":null}]
	}`
	for _, tc := range []struct {
		path, expected string
		want           bool
	}{
		{"status", `"ready"`, true},
		{"response.status", "200", true},
		{"$.response.status", "200", true},
		{"events[0].type", `"first"`, true},
		{"$.events[0].type", `"first"`, true},
		{"$.events[0].type", `"second"`, false},
		{"$.events[*].type", `"second"`, true},
		{"$.events[*].type", `"absent"`, false},
		{"$.events[?(@.active)]", `{"active":true}`, true},
		{"$.events[?(@.active)]", `{"active":false,"type":"second"}`, true},
		{"$.events[?(@.active)]", `{"active":null}`, true},
		{"$.events[?(@.active)]", `{"type":"first"}`, false},
		{"$.events[?(@.active == true)].type", `"second"`, false},
		{"$.events[?(@.active == true)].active", "true", true},
		{"events[3].active", "null", true},
		{"events[0].active", "null", false},
		{"events[10]", "null", false},
		{"event-id", "9007199254740993", true},
		{"event-id", "9007199254740992", false},
		{"response.status", "200.0", true},
		{"response.status", `"200"`, false},
	} {
		t.Run(tc.path+"="+tc.expected, func(t *testing.T) {
			m, err := NewJSONMatcher([]JSONCondition{{Path: tc.path, Expected: []byte(tc.expected)}})
			if err != nil {
				t.Fatal(err)
			}
			if got := m.Match([]byte(payload)); got != tc.want {
				t.Fatalf("Match = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestJSONMatcherNumbers(t *testing.T) {
	for _, tc := range []struct {
		actual, expected string
		want             bool
	}{
		{"1", "1.0", true},
		{"1", "1e0", true},
		{"0", "-0", true},
		{"9007199254740992", "9007199254740993", false},
		{"9007199254740993.0", "9007199254740993", true},
		{"1.00000000000000001", "1", false},
		{`{"a":[1,{"x":0}],"b":true}`, `{"b":true,"a":[1.0,{"x":-0}]}`, true},
		{`{"a":null}`, `{"b":null}`, false},
		{`[1,2]`, `[2,1]`, false},
		{`[1]`, `[1,2]`, false},
		{"1E+4096", "10e4095", true},
		{"1e4097", "10e4096", false},
		{"10e-4097", "1e-4096", false},
		{"1e99999999999999", "1", false},
		{"1." + strings.Repeat("0", 4095), "1", false},
	} {
		m, err := NewJSONMatcher([]JSONCondition{{Path: "$", Expected: []byte(tc.expected)}})
		if err != nil {
			t.Fatal(err)
		}
		if got := m.Match([]byte(tc.actual)); got != tc.want {
			t.Errorf("Match(%.40s, %s) = %v, want %v", tc.actual, tc.expected, got, tc.want)
		}
	}
}

func TestJSONMatcherInvalidInput(t *testing.T) {
	for _, path := range []string{"", "event..id", "events[", "$.events[?(@.active]"} {
		if _, err := NewJSONMatcher([]JSONCondition{{Path: path, Expected: []byte("true")}}); err == nil {
			t.Errorf("accepted invalid path %q", path)
		}
	}
	if _, err := NewJSONMatcher([]JSONCondition{{Path: "ok", Expected: []byte("true false")}}); err == nil {
		t.Error("accepted invalid expected value")
	}
	m, err := NewJSONMatcher([]JSONCondition{{Path: "ok", Expected: []byte("true")}})
	if err != nil {
		t.Fatal(err)
	}
	if m.Match([]byte(`{"ok":true} {}`)) {
		t.Error("accepted multiple documents")
	}
}
