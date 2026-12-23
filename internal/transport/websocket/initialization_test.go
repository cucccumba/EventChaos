package websocket

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/event"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
)

func TestInitializeSteps(t *testing.T) {
	ctx, client, peer := wsutil.NewPair(t)
	opts := InitializationOptions{
		Steps: []InitializationStep{
			{Message: InitialMessage{Type: ws.MessageText, Payload: []byte("hello")}},
			initStep("login"), initStep("subscribe"),
		}, MaxPendingEvents: 2, MaxPendingBytes: 4,
	}
	type result struct {
		events []event.Event
		err    error
	}
	done := make(chan result, 1)
	go func() { events, err := Initialize(ctx, client, opts); done <- result{events, err} }()
	for i, want := range []string{"hello", "login", "subscribe"} {
		kind, data, err := peer.Read(ctx)
		if err != nil || kind != ws.MessageText || string(data) != want {
			t.Fatalf("step %d: received %q (%v), error %v", i, data, kind, err)
		}
		if i == 0 {
			continue
		}
		kind = ws.MessageText
		if i == 2 {
			kind = ws.MessageBinary
		}
		if err := peer.Write(ctx, kind, []byte(want[:2])); err != nil {
			t.Fatal(err)
		}
		if err := peer.Write(ctx, ws.MessageText, []byte("ok")); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case got := <-done:
		if got.err != nil || len(got.events) != 2 {
			t.Fatalf("Initialize = %+v, %v", got.events, got.err)
		}
		for i, want := range []struct{ payload, kind string }{{"lo", "text"}, {"su", "binary"}} {
			ev := got.events[i]
			if string(ev.Payload) != want.payload || string(ev.Headers[MessageTypeHeader]) != want.kind {
				t.Errorf("event %d = %+v, want %+v", i, ev, want)
			}
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

type failingResponseMatcher struct{ err error }

func (m failingResponseMatcher) Validate() error                            { return nil }
func (m failingResponseMatcher) Match(ws.MessageType, []byte) (bool, error) { return false, m.err }

func TestInitializeResponseFailures(t *testing.T) {
	failure := errors.New("matcher failed")
	fail := failingResponseMatcher{failure}
	ok := exactResponse("ok")
	reject := exactResponse("no")
	for _, tc := range []struct {
		name            string
		success, reject ResponseMatcher
		replies         []string
		want            error
	}{
		{"rejected", ok, reject, []string{"no"}, ErrInitializationRejected},
		{"reject wins", ok, ok, []string{"ok"}, ErrInitializationRejected},
		{"success error", fail, nil, []string{"ok"}, ErrResponseMatching},
		{"reject error", ok, fail, []string{"ok"}, ErrResponseMatching},
		{"events limit", ok, nil, []string{"a", "b"}, ErrPendingEventsLimit},
		{"bytes limit", ok, nil, []string{"abc"}, ErrPendingBytesLimit},
		{"timeout", ok, nil, nil, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, client, peer := wsutil.NewPair(t)
			step := initStep("login")
			step.SuccessMatcher, step.RejectMatcher = tc.success, tc.reject
			if tc.want == context.DeadlineExceeded {
				step.ResponseTimeout = 20 * time.Millisecond
			}
			for _, s := range tc.replies {
				if err := peer.Write(ctx, ws.MessageText, []byte(s)); err != nil {
					t.Fatal(err)
				}
			}
			opts := InitializationOptions{Steps: []InitializationStep{step}, MaxPendingEvents: 1, MaxPendingBytes: 2}
			events, err := Initialize(ctx, client, opts)
			if !errors.Is(err, tc.want) || len(events) != 0 || !strings.Contains(err.Error(), "initialization step 0") {
				t.Fatalf("Initialize = %v, %v, want %v", events, err, tc.want)
			}
			if tc.want == ErrResponseMatching && !errors.Is(err, failure) {
				t.Errorf("lost matcher cause: %v", err)
			}
			if ctx.Err() != nil {
				t.Fatalf("outer deadline reached: %v", ctx.Err())
			}
		})
	}
}

func TestInitializeStopsOnRejection(t *testing.T) {
	ctx, client, peer := wsutil.NewPair(t)
	step := initStep("login")
	step.RejectMatcher = exactResponse("denied")
	opts := InitializationOptions{Steps: []InitializationStep{
		{Message: InitialMessage{Type: ws.MessageText, Payload: []byte("hello")}}, step, initStep("unexpected"),
	}, MaxPendingEvents: 1, MaxPendingBytes: 10}
	if err := peer.Write(ctx, ws.MessageText, []byte("denied")); err != nil {
		t.Fatal(err)
	}
	_, err := Initialize(ctx, client, opts)
	if !errors.Is(err, ErrInitializationRejected) || !strings.Contains(err.Error(), "step 1") {
		t.Fatalf("unexpected rejection: %v", err)
	}
	if err := client.Write(ctx, ws.MessageText, []byte("end")); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"hello", "login", "end"} {
		_, got, err := peer.Read(ctx)
		if err != nil || string(got) != want {
			t.Fatalf("received %q, %v, want %q", got, err, want)
		}
	}
}

func TestInitializeTransportFailure(t *testing.T) {
	for _, name := range []string{"cancel", "custom cause", "read error"} {
		t.Run(name, func(t *testing.T) {
			ctx, client, peer := wsutil.NewPair(t)
			run, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			done := make(chan error, 1)
			go func() {
				_, err := Initialize(run, client, InitializationOptions{Steps: []InitializationStep{initStep("login")}, MaxPendingEvents: 1, MaxPendingBytes: 1})
				done <- err
			}()
			if _, _, err := peer.Read(ctx); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "cancel":
				cancel(nil)
			case "custom cause":
				cancel(errors.New("stop login"))
			case "read error":
				peer.CloseNow()
			}
			select {
			case err := <-done:
				if name == "read error" {
					checkErrorContains(t, err, "read response")
				} else if !errors.Is(err, context.Cause(run)) {
					t.Fatalf("got %v, want %v", err, context.Cause(run))
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestInitializeBeforeRead(t *testing.T) {
	ctx, client, peer := wsutil.NewPair(t)
	if events, err := Initialize(ctx, client, InitializationOptions{}); err != nil || len(events) != 0 {
		t.Fatalf("empty steps: %v, %v", events, err)
	}
	send := InitializationStep{Message: InitialMessage{Type: ws.MessageText, Payload: []byte("first")}}
	_, err := Initialize(ctx, client, InitializationOptions{Steps: []InitializationStep{send, {}}})
	checkErrorContains(t, err, "initialization step 1")
	if err := client.Write(ctx, ws.MessageText, []byte("end")); err != nil {
		t.Fatal(err)
	}
	if _, data, err := peer.Read(ctx); err != nil || string(data) != "end" {
		t.Fatalf("invalid initialization sent data: %q, %v", data, err)
	}
	canceled, cancel := context.WithCancelCause(ctx)
	cause := errors.New("stop before read")
	cancel(cause)
	if err := awaitResponse(canceled, client, exactResponse("ok"), nil, &pendingBuffer{}); !errors.Is(err, cause) {
		t.Fatalf("awaitResponse = %v", err)
	}
	// Hold the writer so the canceled send cannot complete immediately.
	writer, err := client.Writer(ctx, ws.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Initialize(canceled, client, InitializationOptions{Steps: []InitializationStep{send}})
	if closeErr := writer.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("send cause = %v", err)
	}
	client.CloseNow()
	_, err = Initialize(ctx, client, InitializationOptions{Steps: []InitializationStep{send}})
	checkErrorContains(t, err, "send message")
}
