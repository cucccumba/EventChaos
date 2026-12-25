package matcher

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/theory/jsonpath"
	"github.com/theory/jsonpath/spec"
)

type JSONCondition struct {
	Path     string
	Expected json.RawMessage
}

type JSONMatcher struct {
	conditions []compiledCondition
}

type compiledCondition struct {
	path     *jsonpath.Path
	expected any
}

// ParseJSONPath preserves literal field names in legacy dotted paths.
func ParseJSONPath(path string) (*jsonpath.Path, error) {
	if !strings.HasPrefix(path, "$") && !strings.ContainsAny(path, "[]") {
		var segments []*spec.Segment
		for name := range strings.SplitSeq(path, ".") {
			if strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("invalid JSON condition path %q", path)
			}
			segments = append(segments, spec.Child(spec.Name(name)))
		}
		return jsonpath.New(spec.Query(true, segments...)), nil
	}

	if !strings.HasPrefix(path, "$") {
		path = "$." + path
	}
	query, err := jsonpath.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON condition path %q: %w", path, err)
	}
	return query, nil
}

func NewJSONMatcher(conditions []JSONCondition) (JSONMatcher, error) {
	var m JSONMatcher
	for _, c := range conditions {
		path, err := ParseJSONPath(c.Path)
		if err != nil {
			return JSONMatcher{}, err
		}
		expected, ok := decodeJSON(c.Expected)
		if !ok {
			return JSONMatcher{}, fmt.Errorf("invalid expected JSON value for %q", c.Path)
		}
		m.conditions = append(m.conditions, compiledCondition{path, expected})
	}
	return m, m.Validate()
}

func (m JSONMatcher) Validate() error {
	if len(m.conditions) == 0 {
		return fmt.Errorf("JSON matcher requires conditions")
	}
	return nil
}

func (m JSONMatcher) Match(payload []byte) bool {
	document, ok := decodeJSON(payload)
	if !ok || len(m.conditions) == 0 {
		return false
	}
	for _, c := range m.conditions {
		if !c.matches(document) {
			return false
		}
	}
	return true
}

func (c compiledCondition) matches(document any) bool {
	for _, value := range c.path.Select(document) {
		if equalJSON(value, c.expected) {
			return true
		}
	}
	return false
}

func equalJSON(actual, expected any) bool {
	switch a := actual.(type) {
	case map[string]any:
		b, ok := expected.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for key, value := range a {
			other, exists := b[key]
			if !exists || !equalJSON(value, other) {
				return false
			}
		}
		return true
	case []any:
		b, ok := expected.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i, value := range a {
			if !equalJSON(value, b[i]) {
				return false
			}
		}
		return true
	case json.Number:
		b, ok := expected.(json.Number)
		return ok && equalJSONNumbers(a, b)
	default:
		return actual == expected
	}
}

func equalJSONNumbers(a, b json.Number) bool {
	if a == b {
		return true
	}
	if !boundedNumber(a) || !boundedNumber(b) {
		return false
	}
	left, ok := new(big.Rat).SetString(a.String())
	if !ok {
		return false
	}
	right, ok := new(big.Rat).SetString(b.String())
	return ok && left.Cmp(right) == 0
}

// Limit both input size and the power of ten constructed by Rat.SetString.
func boundedNumber(n json.Number) bool {
	const limit = 4096
	if len(n) > limit {
		return false
	}
	if i := strings.IndexAny(n.String(), "eE"); i >= 0 {
		exponent, err := strconv.ParseInt(n.String()[i+1:], 10, 32)
		return err == nil && exponent >= -limit && exponent <= limit
	}
	return true
}

func decodeJSON(data []byte) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, false
	}
	// Decode accepts a stream, but each message must contain exactly one value.
	return value, len(bytes.Trim(data[decoder.InputOffset():], " \t\r\n")) == 0
}
