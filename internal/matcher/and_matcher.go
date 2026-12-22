package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type AndMatcher struct {
	Matchers []EventMatcher
}

func (m AndMatcher) Validate() error {
	if len(m.Matchers) == 0 {
		return fmt.Errorf("No matchers")
	}
	for _, matcher := range m.Matchers {
		if matcher == nil {
			return fmt.Errorf("matcher must not be nil")
		}
		if err := matcher.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func (m AndMatcher) Match(ev event.Event) bool {
	for _, matcher := range m.Matchers {
		if !matcher.Match(ev) {
			return false
		}
	}

	return true
}
