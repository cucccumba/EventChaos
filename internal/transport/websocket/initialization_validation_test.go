package websocket

import (
	"errors"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestInitialMessageValidate(t *testing.T) {
	for _, tc := range []struct {
		msg  InitialMessage
		want string
	}{
		{InitialMessage{ws.MessageText, []byte("hello")}, ""},
		{InitialMessage{ws.MessageText, []byte{255}}, "UTF-8"},
		{InitialMessage{ws.MessageBinary, []byte{255}}, ""},
		{InitialMessage{}, "unsupported initial message type"},
	} {
		checkErrorContains(t, tc.msg.Validate(), tc.want)
	}
}

func initStep(payload string) InitializationStep {
	return InitializationStep{
		Message:        InitialMessage{Type: ws.MessageText, Payload: []byte(payload)},
		SuccessMatcher: exactResponse("ok"), ResponseTimeout: time.Second,
	}
}

func TestInitializationStepValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*InitializationStep)
		want   string
	}{
		{"valid", func(*InitializationStep) {}, ""},
		{"message", func(s *InitializationStep) { s.Message.Type = 0 }, "unsupported"},
		{"send only", func(s *InitializationStep) { s.SuccessMatcher = nil; s.ResponseTimeout = 0 }, ""},
		{"reject only", func(s *InitializationStep) { s.SuccessMatcher = nil; s.RejectMatcher = exactResponse("no") }, "requires a success"},
		{"zero timeout", func(s *InitializationStep) { s.ResponseTimeout = 0 }, "timeout must be positive"},
		{"negative timeout", func(s *InitializationStep) { s.ResponseTimeout = -1 }, "timeout must be positive"},
		{"invalid success", func(s *InitializationStep) { s.SuccessMatcher = PayloadMatcherAdapter{} }, "must not be nil"},
		{"invalid reject", func(s *InitializationStep) { s.RejectMatcher = PayloadMatcherAdapter{} }, "must not be nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := initStep("start")
			tc.change(&s)
			checkErrorContains(t, s.Validate(), tc.want)
		})
	}
}

func TestInitializationOptionsValidate(t *testing.T) {
	step := initStep("start")
	sendOnly := InitializationStep{Message: step.Message}
	for _, tc := range []struct {
		name   string
		steps  []InitializationStep
		events int
		bytes  int64
		want   string
	}{
		{"empty", nil, 0, 0, ""},
		{"send only", []InitializationStep{sendOnly}, 0, 0, ""},
		{"minimum", []InitializationStep{step}, 1, 1, ""},
		{"second invalid", []InitializationStep{step, {}}, 1, 1, "initialization step 1"},
		{"zero events", []InitializationStep{sendOnly, step}, 0, 1, "pending events"},
		{"negative events", []InitializationStep{step}, -1, 1, "pending events"},
		{"zero bytes", []InitializationStep{step}, 1, 0, "pending bytes"},
		{"negative bytes", []InitializationStep{step}, 1, -1, "pending bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := InitializationOptions{Steps: tc.steps, MaxPendingEvents: tc.events, MaxPendingBytes: tc.bytes}
			checkErrorContains(t, o.Validate(), tc.want)
		})
	}
}

func TestPendingBufferAdd(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events int
		bytes  int64
		want   error
	}{
		{"events", 1, 4, ErrPendingEventsLimit},
		{"bytes", 2, 2, ErrPendingBytesLimit},
		{"both", 1, 2, ErrPendingEventsLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := pendingBuffer{maxEvents: tc.events, maxBytes: tc.bytes}
			if err := b.Add(ws.MessageText, []byte("ab")); err != nil {
				t.Fatal(err)
			}
			if err := b.Add(ws.MessageBinary, []byte{255}); !errors.Is(err, tc.want) {
				t.Fatalf("Add = %v, want %v", err, tc.want)
			}
			if len(b.events) != 1 || b.bytes != 2 || string(b.events[0].Payload) != "ab" {
				t.Fatalf("buffer changed: %+v", b)
			}
		})
	}
	b := pendingBuffer{maxEvents: 2, maxBytes: 1}
	if err := b.Add(ws.MessageText, []byte("ab")); !errors.Is(err, ErrPendingBytesLimit) {
		t.Fatalf("oversize: %v", err)
	}
	if err := b.Add(0, []byte("x")); err == nil {
		t.Fatal("accepted unknown message type")
	}
	if err := b.Add(ws.MessageBinary, []byte{255}); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(ws.MessageText, nil); err != nil {
		t.Fatal(err)
	}
	if len(b.events) != 2 || b.bytes != 1 || len(b.events[1].Payload) != 0 {
		t.Fatalf("unexpected buffer: %+v", b)
	}
}
