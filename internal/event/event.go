package event

import (
	"bytes"
	"maps"
	"slices"
	"time"
)

type Event struct {
	ID        string
	Key       []byte
	Payload   []byte
	Headers   map[string][]byte
	Timestamp time.Time
}

func (e Event) Clone() Event {
	clone := e

	clone.Key = slices.Clone(e.Key)
	clone.Payload = slices.Clone(e.Payload)

	if e.Headers != nil {
		clone.Headers = make(map[string][]byte, len(e.Headers))

		for key, value := range e.Headers {
			clone.Headers[key] = slices.Clone(value)
		}
	}

	return clone
}

func (e Event) Equal(other Event) bool {
	return e.ID == other.ID &&
		bytes.Equal(e.Key, other.Key) &&
		bytes.Equal(e.Payload, other.Payload) &&
		maps.EqualFunc(e.Headers, other.Headers, bytes.Equal) &&
		e.Timestamp.Equal(other.Timestamp)
}
