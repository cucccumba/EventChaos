package matcher

import (
	"fmt"

	"github.com/cucccumba/eventchaos/internal/event"
)

type HeaderMatcher struct {
	Name    string
	Matcher PayloadMatcher
}

func (m HeaderMatcher) Validate() error {
	if m.Name == "" {
		return fmt.Errorf("header name must not be empty")
	}

	if m.Matcher == nil {
		return fmt.Errorf("payload matcher must not be nil")
	}

	return m.Matcher.Validate()
}

func (m HeaderMatcher) Match(ev event.Event) bool {
	value, exists := ev.Headers[m.Name]
	if !exists {
		return false
	}

	return m.Matcher.Match(value)
}
