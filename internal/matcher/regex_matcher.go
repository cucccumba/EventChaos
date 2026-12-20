package matcher

import (
	"fmt"
	"regexp"
)

type RegexMatcher struct {
	Pattern *regexp.Regexp
}

func (m RegexMatcher) Validate() error {
	if m.Pattern == nil {
		return fmt.Errorf("regex pattern must not be nil")
	}

	return nil
}

func (m RegexMatcher) Match(payload []byte) bool {
	return m.Pattern.Match(payload)
}
