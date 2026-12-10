package websocket

import (
	"bytes"
	"fmt"
	"regexp"

	ws "github.com/coder/websocket"
)

type ResponseMatcher interface {
	Validate() error

	Match(
		messageType ws.MessageType,
		payload []byte,
	) (bool, error)
}

type ExactMatcher struct {
	Expected []byte
}

func (m ExactMatcher) Validate() error {
	return nil
}

func (m ExactMatcher) Match(
	_ ws.MessageType,
	payload []byte,
) (bool, error) {
	return bytes.Equal(payload, m.Expected), nil
}

type ContainsMatcher struct {
	Expected []byte
}

func (m ContainsMatcher) Validate() error {
	if len(m.Expected) == 0 {
		return fmt.Errorf("contains pattern must not be empty")
	}

	return nil
}

func (m ContainsMatcher) Match(
	_ ws.MessageType,
	payload []byte,
) (bool, error) {
	return bytes.Contains(payload, m.Expected), nil
}

type RegexMatcher struct {
	Pattern *regexp.Regexp
}

func (m RegexMatcher) Validate() error {
	if m.Pattern == nil {
		return fmt.Errorf("regex pattern must not be nil")
	}

	return nil
}

func (m RegexMatcher) Match(
	messageType ws.MessageType,
	payload []byte,
) (bool, error) {
	if messageType != ws.MessageText {
		return false, nil
	}

	return m.Pattern.Match(payload), nil
}
