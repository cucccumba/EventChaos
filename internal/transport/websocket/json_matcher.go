package websocket

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	ws "github.com/coder/websocket"
)

type JSONCondition struct {
	Path     string
	Expected json.RawMessage
}

type JSONMatcher struct {
	MatchConditions  []JSONCondition
	RejectConditions []JSONCondition
}

func (m JSONMatcher) Validate() error {
	if len(m.MatchConditions) == 0 {
		return fmt.Errorf("JSON matcher requires match conditions")
	}

	groups := [][]JSONCondition{
		m.MatchConditions,
		m.RejectConditions,
	}

	for _, conditions := range groups {
		for _, condition := range conditions {
			for _, part := range strings.Split(condition.Path, ".") {
				if part == "" {
					return fmt.Errorf("invalid JSON condition path")
				}
			}

			if !json.Valid(condition.Expected) {
				return fmt.Errorf("invalid expected JSON value")
			}
		}
	}

	return nil
}

func (m JSONMatcher) Match(
	messageType ws.MessageType,
	payload []byte,
) (bool, error) {
	if messageType != ws.MessageText {
		return false, nil
	}

	var document map[string]json.RawMessage

	if err := json.Unmarshal(payload, &document); err != nil {
		return false, nil
	}

	if len(m.RejectConditions) > 0 &&
		matchesConditions(document, m.RejectConditions) {
		return false, fmt.Errorf(
			"server rejected initialization request",
		)
	}

	return matchesConditions(document, m.MatchConditions), nil
}

func matchesConditions(
	document map[string]json.RawMessage,
	conditions []JSONCondition,
) bool {
	for _, condition := range conditions {
		value, found := resolveJSONPath(
			document,
			condition.Path,
		)

		if !found || !equalJSON(value, condition.Expected) {
			return false
		}
	}

	return true
}

func resolveJSONPath(
	document map[string]json.RawMessage,
	path string,
) (json.RawMessage, bool) {
	parts := strings.Split(path, ".")

	for i, part := range parts {
		value, found := document[part]
		if !found {
			return nil, false
		}

		if i == len(parts)-1 {
			return value, true
		}

		var nested map[string]json.RawMessage

		if err := json.Unmarshal(value, &nested); err != nil {
			return nil, false
		}

		document = nested
	}

	return nil, false
}

func equalJSON(a, b json.RawMessage) bool {
	var left, right any

	leftDecoder := json.NewDecoder(bytes.NewReader(a))
	leftDecoder.UseNumber()

	rightDecoder := json.NewDecoder(bytes.NewReader(b))
	rightDecoder.UseNumber()

	if err := leftDecoder.Decode(&left); err != nil {
		return false
	}

	if err := rightDecoder.Decode(&right); err != nil {
		return false
	}

	return reflect.DeepEqual(left, right)
}
