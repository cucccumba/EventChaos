package matcher

import "github.com/cucccumba/eventchaos/internal/event"

type PayloadMatcher interface {
	Validate() error
	Match(payload []byte) bool
}

type EventMatcher interface {
	Validate() error
	Match(event.Event) bool
}
