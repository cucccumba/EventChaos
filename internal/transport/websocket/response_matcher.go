package websocket

import (
	"fmt"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/matcher"
)

type ResponseMatcher interface {
	Validate() error

	Match(
		messageType ws.MessageType,
		payload []byte,
	) (bool, error)
}

type PayloadMatcherAdapter struct {
	Matcher  matcher.PayloadMatcher
	TextOnly bool
}

func (m PayloadMatcherAdapter) Validate() error {
	if m.Matcher == nil {
		return fmt.Errorf("Matcher must not be nil")
	}
	return m.Matcher.Validate()
}

func (m PayloadMatcherAdapter) Match(
	messageType ws.MessageType,
	payload []byte,
) (bool, error) {
	if m.TextOnly && messageType != ws.MessageText {
		return false, nil
	}

	return m.Matcher.Match(payload), nil
}
