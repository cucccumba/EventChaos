package schedule

import (
	"testing"
	"time"
)

func newTestSchedule(t *testing.T, cfg Config) (*Schedule, time.Time) {
	t.Helper()
	startedAt := time.Unix(1000, 0)
	s, err := New(cfg, startedAt)
	if err != nil {
		t.Fatal(err)
	}
	return s, startedAt
}

func TestNew(t *testing.T) {
	startedAt := time.Unix(1000, 0)
	tests := []struct {
		name    string
		config  Config
		want    State
		wantErr bool
	}{
		{name: "empty config", want: Active},
		{name: "time-based start", config: Config{StartAfter: time.Second}, want: Pending},
		{name: "duration only", config: Config{Duration: time.Second}, want: Active},
		{name: "delayed start", config: Config{StartAfterEvents: 10}, want: Pending},
		{name: "limited events", config: Config{MaxEvents: 10}, want: Active},
		{name: "delayed and limited", config: Config{StartAfterEvents: 10, MaxEvents: 5}, want: Pending},
		{name: "conflicting starts", config: Config{StartAfterEvents: 10, StartAfter: time.Second}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := New(tt.config, startedAt)
			if tt.wantErr {
				if err == nil || s != nil {
					t.Fatalf("New() = (%v, %v), want nil schedule and an error", s, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := s.State(); got != tt.want {
				t.Errorf("initial State() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestScheduleAllowEvent(t *testing.T) {
	tests := []struct {
		name     string
		config   Config
		expected []bool
	}{
		{
			name:     "unlimited",
			expected: []bool{true, true, true, true},
		},
		{
			name:     "skip first three",
			config:   Config{StartAfterEvents: 3},
			expected: []bool{false, false, false, true, true},
		},
		{
			name:     "allow first three",
			config:   Config{MaxEvents: 3},
			expected: []bool{true, true, true, false, false},
		},
		{
			name:     "skip two then allow three",
			config:   Config{StartAfterEvents: 2, MaxEvents: 3},
			expected: []bool{false, false, true, true, true, false, false},
		},
		{
			name:     "allow only second event",
			config:   Config{StartAfterEvents: 1, MaxEvents: 1},
			expected: []bool{false, true, false, false},
		},
		{
			name:     "allow only first event",
			config:   Config{MaxEvents: 1},
			expected: []bool{true, false, false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, startedAt := newTestSchedule(t, tt.config)
			for i, want := range tt.expected {
				now := startedAt.Add(time.Duration(i) * time.Second)
				if got := s.AllowEvent(now); got != want {
					t.Errorf("event %d: AllowEvent() = %t, want %t", i+1, got, want)
				}
			}
		})
	}
}

func TestScheduleStateTransitions(t *testing.T) {
	s, startedAt := newTestSchedule(t, Config{StartAfterEvents: 2, MaxEvents: 2})
	for i, want := range []State{Pending, Pending, Active, Expired, Expired} {
		s.AllowEvent(startedAt.Add(time.Duration(i) * time.Second))
		if got := s.State(); got != want {
			t.Errorf("after event %d: State() = %v, want %v", i+1, got, want)
		}
	}
}

func TestScheduleIndependentInstances(t *testing.T) {
	cfg := Config{StartAfterEvents: 1, MaxEvents: 2}
	first, startedAt := newTestSchedule(t, cfg)
	second, _ := newTestSchedule(t, cfg)

	for i := range 3 {
		first.AllowEvent(startedAt.Add(time.Duration(i) * time.Second))
	}
	if first.State() != Expired || second.State() != Pending {
		t.Fatalf("states = (%v, %v), want (Expired, Pending)", first.State(), second.State())
	}
	for i, want := range []bool{false, true, true, false} {
		if got := second.AllowEvent(startedAt.Add(time.Duration(i) * time.Second)); got != want {
			t.Errorf("second schedule event %d: AllowEvent() = %t, want %t", i+1, got, want)
		}
	}
}

type eventCheck struct {
	at      time.Duration
	allowed bool
	state   State
}

func checkScheduleEvents(t *testing.T, cfg Config, events []eventCheck) {
	t.Helper()
	s, startedAt := newTestSchedule(t, cfg)
	for _, event := range events {
		allowed := s.AllowEvent(startedAt.Add(event.at))
		if allowed != event.allowed || s.State() != event.state {
			t.Errorf("at %v: AllowEvent() = %t, State() = %v, want %t, %v",
				event.at, allowed, s.State(), event.allowed, event.state)
		}
	}
}

func TestScheduleTimeBasedActivation(t *testing.T) {
	cfg := Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}
	checkScheduleEvents(t, cfg, []eventCheck{
		{0, false, Pending},
		{9 * time.Second, false, Pending},
		{10 * time.Second, true, Active},
		{25 * time.Second, true, Active},
		{40*time.Second - time.Nanosecond, true, Active},
		{40 * time.Second, false, Expired},
		{41 * time.Second, false, Expired},
	})
}

func TestScheduleEventStartWithDuration(t *testing.T) {
	cfg := Config{StartAfterEvents: 2, Duration: 10 * time.Second}
	checkScheduleEvents(t, cfg, []eventCheck{
		{time.Second, false, Pending},
		{5 * time.Second, false, Pending},
		{20 * time.Second, true, Active},
		{29 * time.Second, true, Active},
		{30 * time.Second, false, Expired},
	})
}

func TestScheduleDurationOnly(t *testing.T) {
	checkScheduleEvents(t, Config{Duration: 10 * time.Second}, []eventCheck{
		{5 * time.Second, true, Active},
		{10 * time.Second, false, Expired},
	})
}

func TestScheduleStartAfterOnly(t *testing.T) {
	checkScheduleEvents(t, Config{StartAfter: 10 * time.Second}, []eventCheck{
		{10*time.Second - time.Nanosecond, false, Pending},
		{10 * time.Second, true, Active},
		{24 * time.Hour, true, Active},
	})
}

func TestScheduleMaxEventsBeforeDuration(t *testing.T) {
	cfg := Config{MaxEvents: 2, Duration: 10 * time.Second}
	checkScheduleEvents(t, cfg, []eventCheck{
		{time.Second, true, Active},
		{2 * time.Second, true, Expired},
		{3 * time.Second, false, Expired},
	})
}

func TestScheduleDurationBeforeMaxEvents(t *testing.T) {
	cfg := Config{MaxEvents: 3, Duration: 10 * time.Second}
	checkScheduleEvents(t, cfg, []eventCheck{
		{time.Second, true, Active},
		{10 * time.Second, false, Expired},
		{11 * time.Second, false, Expired},
	})
}

func TestScheduleAdvanceWithoutEvents(t *testing.T) {
	cfg := Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}
	s, startedAt := newTestSchedule(t, cfg)
	for _, tt := range []struct {
		at   time.Duration
		want State
	}{
		{9 * time.Second, Pending},
		{10 * time.Second, Active},
		{40 * time.Second, Expired},
		{41 * time.Second, Expired},
	} {
		s.Advance(startedAt.Add(tt.at))
		if got := s.State(); got != tt.want {
			t.Errorf("after Advance at %v: State() = %v, want %v", tt.at, got, tt.want)
		}
	}
}

func TestScheduleAdvanceDoesNotConsumeEvents(t *testing.T) {
	s, startedAt := newTestSchedule(t, Config{StartAfterEvents: 2, MaxEvents: 2})
	for i, want := range []bool{false, false, true, true, false} {
		now := startedAt.Add(time.Duration(i) * time.Second)
		before := s.State()
		s.Advance(now)
		if got := s.State(); got != before {
			t.Errorf("Advance before event %d changed state from %v to %v", i+1, before, got)
		}
		if got := s.AllowEvent(now); got != want {
			t.Errorf("event %d: AllowEvent() = %t, want %t", i+1, got, want)
		}
	}
}

func TestScheduleExpiresAt(t *testing.T) {
	check := func(s *Schedule, want time.Time) {
		t.Helper()
		got, ok := s.ExpiresAt()
		if ok != !want.IsZero() || !got.Equal(want) {
			t.Errorf("ExpiresAt() = (%v, %t), want (%v, %t)", got, ok, want, !want.IsZero())
		}
	}

	unlimited, _ := newTestSchedule(t, Config{})
	check(unlimited, time.Time{})

	timed, startedAt := newTestSchedule(t, Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second})
	deadline := startedAt.Add(40 * time.Second)
	check(timed, deadline)
	timed.Advance(startedAt.Add(15 * time.Second))
	check(timed, deadline)
	timed.Advance(deadline)
	check(timed, time.Time{})

	counted, startedAt := newTestSchedule(t, Config{StartAfterEvents: 1, MaxEvents: 2, Duration: 10 * time.Second})
	check(counted, time.Time{})
	counted.AllowEvent(startedAt.Add(time.Second))
	check(counted, time.Time{})
	counted.AllowEvent(startedAt.Add(20 * time.Second))
	check(counted, startedAt.Add(30*time.Second))
	counted.AllowEvent(startedAt.Add(21 * time.Second))
	check(counted, time.Time{})
}

func TestScheduleLateFirstEvent(t *testing.T) {
	cfg := Config{StartAfter: 10 * time.Second, Duration: 30 * time.Second}
	checkScheduleEvents(t, cfg, []eventCheck{
		{41 * time.Second, false, Expired},
	})
}

func TestScheduleTimeStartWithMaxEvents(t *testing.T) {
	cfg := Config{StartAfter: 10 * time.Second, MaxEvents: 2}
	checkScheduleEvents(t, cfg, []eventCheck{
		{time.Second, false, Pending},
		{9 * time.Second, false, Pending},
		{10 * time.Second, true, Active},
		{11 * time.Second, true, Expired},
		{12 * time.Second, false, Expired},
	})
}

func TestStateString(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{Pending, "pending"},
		{Active, "active"},
		{Expired, "expired"},
		{State(255), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Errorf(
					"State(%d).String() = %q, want %q",
					tt.state,
					got,
					tt.want,
				)
			}
		})
	}
}
