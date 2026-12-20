package engine

import (
	"testing"
	"time"
)

func TestFlushTimerInitiallyDisabled(t *testing.T) {
	var timer flushTimer
	if timer.C() != nil {
		t.Fatal("initial timer channel should be nil")
	}
}

func TestFlushTimerUpdate(t *testing.T) {
	var timer flushTimer
	defer timer.Stop()
	deadline := time.Now().Add(time.Hour)
	timer.Update(deadline, true)
	if timer.C() == nil || !timer.deadline.Equal(deadline) {
		t.Fatal("update should arm the timer for the requested deadline")
	}
}

func TestFlushTimerUnchangedDeadline(t *testing.T) {
	var timer flushTimer
	defer timer.Stop()
	deadline := time.Now().Add(time.Hour)
	timer.Update(deadline, true)
	first := timer.C()
	timer.Update(deadline.UTC(), true)
	if first == nil || timer.C() != first {
		t.Fatal("equal deadlines should keep the same timer channel")
	}
}

func TestFlushTimerChangedDeadline(t *testing.T) {
	var timer flushTimer
	defer timer.Stop()
	deadline := time.Now().Add(time.Hour)
	timer.Update(deadline, true)
	first := timer.timer
	timer.Update(deadline.Add(time.Hour), true)
	if timer.C() == nil || timer.timer == first {
		t.Fatal("changed deadline should replace the timer")
	}
	if first.Stop() {
		t.Fatal("replaced timer was still running")
	}
}

func TestFlushTimerDisabled(t *testing.T) {
	var timer flushTimer
	timer.Update(time.Now().Add(time.Hour), true)
	first := timer.timer
	timer.Update(time.Time{}, false)
	if timer.C() != nil || !timer.deadline.IsZero() {
		t.Fatal("disabling should clear the channel and deadline")
	}
	if first.Stop() {
		t.Fatal("disabled timer was still running")
	}
}

func TestFlushTimerOverdue(t *testing.T) {
	var timer flushTimer
	defer timer.Stop()
	timer.Update(time.Now().Add(-time.Hour), true)
	select {
	case <-timer.C():
	case <-time.After(time.Second):
		t.Fatal("overdue timer did not fire")
	}
}

func TestFlushTimerStopIdempotent(t *testing.T) {
	var timer flushTimer
	timer.Update(time.Now().Add(time.Hour), true)
	timer.Stop()
	timer.Stop()
	if timer.C() != nil || !timer.deadline.IsZero() {
		t.Fatal("timer should remain disabled after repeated stops")
	}
}
