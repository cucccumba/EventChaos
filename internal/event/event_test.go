package event

import (
	"reflect"
	"testing"
	"time"
)

func sampleEvent() Event {
	return Event{
		ID:        "event-1",
		Key:       []byte("key"),
		Payload:   []byte("payload"),
		Headers:   map[string][]byte{"source": []byte("test"), "nil": nil, "empty": {}},
		Timestamp: time.Unix(123, 0).UTC(),
	}
}

func TestClone(t *testing.T) {
	original := sampleEvent()
	clone := original.Clone()
	if !reflect.DeepEqual(clone, original) {
		t.Fatalf("Clone() = %#v, want %#v", clone, original)
	}

	clone.Key[0]++
	clone.Payload[0]++
	clone.Headers["source"][0]++
	delete(clone.Headers, "nil")
	if want := sampleEvent(); !reflect.DeepEqual(original, want) {
		t.Errorf("mutating clone changed original to %#v, want %#v", original, want)
	}
}

func TestClonePreservesNilAndEmptyFields(t *testing.T) {
	for _, original := range []Event{
		{},
		{Key: []byte{}, Payload: []byte{}, Headers: map[string][]byte{}},
	} {
		if clone := original.Clone(); !reflect.DeepEqual(clone, original) {
			t.Errorf("Clone() = %#v, want %#v", clone, original)
		}
	}
}

func TestEqual(t *testing.T) {
	original := sampleEvent()
	tests := []struct {
		name   string
		change func(*Event)
		want   bool
	}{
		{"same contents", func(*Event) {}, true},
		{"same instant", func(e *Event) { e.Timestamp = e.Timestamp.In(time.FixedZone("UTC+1", 3600)) }, true},
		{"empty header value", func(e *Event) { e.Headers["nil"] = []byte{} }, true},
		{"different ID", func(e *Event) { e.ID = "event-2" }, false},
		{"different key", func(e *Event) { e.Key[0]++ }, false},
		{"different payload", func(e *Event) { e.Payload[0]++ }, false},
		{"different header value", func(e *Event) { e.Headers["source"][0]++ }, false},
		{"different header name", func(e *Event) { delete(e.Headers, "nil"); e.Headers["other"] = nil }, false},
		{"different instant", func(e *Event) { e.Timestamp = e.Timestamp.Add(time.Nanosecond) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			other := sampleEvent()
			tt.change(&other)
			if got := original.Equal(other); got != tt.want {
				t.Errorf("Equal() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestEqualNilAndEmptyFields(t *testing.T) {
	empty := Event{Key: []byte{}, Payload: []byte{}, Headers: map[string][]byte{}}
	if !(Event{}).Equal(empty) {
		t.Error("expected nil and empty fields to compare equal")
	}
}
