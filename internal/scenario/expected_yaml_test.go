package scenario

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDecodeJSONExpectedNumbers(t *testing.T) {
	sc, err := Decode(strings.NewReader(`
transforms:
  - type: drop
    probability: 0.5
    when:
      type: payload
      matcher:
        type: json
        match:
          - path: $.x
            expected: [1e400, "1e400", !!str 1.0, -.1234567890123456789, 9007199254740993.]
`))
	if err != nil {
		t.Fatal(err)
	}
	params := sc.Transforms[0].Params
	if params["probability"] != 0.5 {
		t.Fatalf("unexpected probability %v", params["probability"])
	}
	when := params["when"].(map[string]any)
	matcher := when["matcher"].(map[string]any)
	condition := matcher["match"].([]any)[0].(map[string]any)
	got, err := json.Marshal(condition["expected"])
	if err != nil {
		t.Fatal(err)
	}
	const want = `[1e400,"1e400","1.0",-0.1234567890123456789,9007199254740993.0]`
	if string(got) != want {
		t.Fatalf("expected JSON = %s, want %s", got, want)
	}
}
