package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type EventPayloadMatcher struct {
	Matcher PayloadMatcher
}

func (m EventPayloadMatcher) Validate() error {
	if m.Matcher == nil {
		return fmt.Errorf("payload matcher must not be nil")
	}

	return m.Matcher.Validate()
}

func (m EventPayloadMatcher) Match(ev event.Event) bool {
	return m.Matcher.Match(ev.Payload)
}
