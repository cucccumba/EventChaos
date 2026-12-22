package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type KeyMatcher struct {
	Matcher PayloadMatcher
}

func (m KeyMatcher) Validate() error {
	if m.Matcher == nil {
		return fmt.Errorf("payload matcher must not be nil")
	}

	return m.Matcher.Validate()
}

func (m KeyMatcher) Match(ev event.Event) bool {
	return m.Matcher.Match(ev.Key)
}
