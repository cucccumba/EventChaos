package matcher

import (
	"bytes"
	"fmt"
)

type ContainsMatcher struct {
	Expected []byte
}

func (m ContainsMatcher) Validate() error {
	if len(m.Expected) == 0 {
		return fmt.Errorf("contains pattern must not be empty")
	}

	return nil
}

func (m ContainsMatcher) Match(payload []byte) bool {
	return bytes.Contains(payload, m.Expected)
}
