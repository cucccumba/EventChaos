package matcher

import "bytes"

type ExactMatcher struct {
	Expected []byte
}

func (m ExactMatcher) Validate() error {
	return nil
}

func (m ExactMatcher) Match(payload []byte) bool {
	return bytes.Equal(payload, m.Expected)
}
