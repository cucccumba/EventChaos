package matcher

import "testing"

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
		{"response.status", "200.0", false},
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
