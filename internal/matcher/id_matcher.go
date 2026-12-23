package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type IDMatcher struct {
	Matcher PayloadMatcher
}

func (m IDMatcher) Validate() error {
	if m.Matcher == nil {
		return fmt.Errorf("payload matcher must not be nil")
	}

	return m.Matcher.Validate()
}

func (m IDMatcher) Match(ev event.Event) bool {
	return m.Matcher.Match([]byte(ev.ID))
}
