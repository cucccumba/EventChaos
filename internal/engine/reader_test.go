package engine

import (
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/synctest"

	"github.com/cucccumba/eventchaos/internal/event"
)

type interruptibleTestSource struct {
	next func(context.Context) (event.Event, error)
}

func (s interruptibleTestSource) Next(
	ctx context.Context,
) (event.Event, error) {
	return s.next(ctx)
}

func (s interruptibleTestSource) SupportsInterruptibleRead() bool {
	return true
}

func TestSourceReaderNoPrefetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		r := newSourceReader(t.Context(), interruptibleTestSource{func(context.Context) (event.Event, error) {
			calls++
			return event.Event{}, nil
		}})
		defer r.stop()
		synctest.Wait()
		if calls != 0 {
			t.Fatalf("idle source received %d calls", calls)
		}
	})
}

func checkSourceRead(t *testing.T, want event.Event, wantErr error) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		r := newSourceReader(t.Context(), interruptibleTestSource{func(context.Context) (event.Event, error) {
			calls++
			return want, wantErr
		}})
		defer r.stop()
		r.requests <- struct{}{}
		got := <-r.results
		synctest.Wait()
		if calls != 1 || !reflect.DeepEqual(got.event, want) || got.err != wantErr {
			t.Fatalf("got (%+v, %v) after %d calls, want (%+v, %v) after one call", got.event, got.err, calls, want, wantErr)
		}
	})
}

func TestSourceReaderRead(t *testing.T) {
	checkSourceRead(t, event.Event{ID: "first", Payload: []byte("message")}, nil)
}

func TestSourceReaderEOF(t *testing.T) {
	checkSourceRead(t, event.Event{}, io.EOF)
}

func TestSourceReaderError(t *testing.T) {
	checkSourceRead(t, event.Event{}, errors.New("source failed"))
}

func TestSourceReaderStopIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSourceReader(t.Context(), interruptibleTestSource{})
		synctest.Wait()
		if got, ok := r.stop(); ok {
			t.Fatalf("idle stop returned %+v", got)
		}
		select {
		case <-r.done:
		default:
			t.Fatal("reader still running after stop")
		}
	})
}

func TestSourceReaderStopBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		r := newSourceReader(t.Context(), interruptibleTestSource{func(ctx context.Context) (event.Event, error) {
			close(started)
			<-ctx.Done()
			return event.Event{}, ctx.Err()
		}})
		r.requests <- struct{}{}
		<-started
		synctest.Wait()
		if got, ok := r.stop(); !ok || got.err != context.Canceled {
			t.Fatalf("stop returned (%+v, %t), want canceled read", got, ok)
		}
	})
}

func TestSourceReaderStopPendingResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := event.Event{ID: "pending"}
		r := newSourceReader(t.Context(), interruptibleTestSource{func(context.Context) (event.Event, error) {
			return want, nil
		}})
		r.requests <- struct{}{}
		synctest.Wait()
		if got, ok := r.stop(); !ok || got.err != nil || !reflect.DeepEqual(got.event, want) {
			t.Fatalf("stop returned (%+v, %t), want pending event %+v", got, ok, want)
		}
	})
}

func TestSourceReaderStopIdempotent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSourceReader(t.Context(), interruptibleTestSource{})
		for i := 1; i <= 2; i++ {
			if got, ok := r.stop(); ok {
				t.Fatalf("stop call %d returned unexpected result %+v", i, got)
			}
		}
	})
}
