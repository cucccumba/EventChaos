package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type NotMatcher struct {
	Matcher EventMatcher
}

func (m NotMatcher) Validate() error {
	if m.Matcher == nil {
		return fmt.Errorf("matcher must not be nil")
	}

	return m.Matcher.Validate()
}

func (m NotMatcher) Match(ev event.Event) bool {
	return !m.Matcher.Match(ev)
}
