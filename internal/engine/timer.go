package engine

import "time"

type flushTimer struct {
	timer    *time.Timer
	deadline time.Time
}

func (t *flushTimer) C() <-chan time.Time {
	if t.timer == nil {
		return nil
	}

	return t.timer.C
}

func (t *flushTimer) Stop() {
	if t.timer != nil {
		t.timer.Stop()
		t.timer = nil
	}

	t.deadline = time.Time{}
}

func (t *flushTimer) Update(
	deadline time.Time,
	active bool,
) {
	if !active {
		t.Stop()
		return
	}

	if t.timer != nil && t.deadline.Equal(deadline) {
		return
	}

	t.Stop()

	t.deadline = deadline
	t.timer = time.NewTimer(time.Until(deadline))
}
