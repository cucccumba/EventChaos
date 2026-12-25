package schedule

import (
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name    string
		config  Config
		want    State
		wantErr bool
	}{
		{name: "empty config", want: Active},
		{name: "delayed start", config: Config{StartAfterEvents: 10}, want: Pending},
		{name: "limited events", config: Config{MaxEvents: 10}, want: Active},
		{name: "delayed and limited", config: Config{StartAfterEvents: 10, MaxEvents: 5}, want: Pending},
		{name: "conflicting starts", config: Config{StartAfterEvents: 10, StartAfter: time.Second}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := New(tt.config)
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
			s, err := New(tt.config)
			if err != nil {
				t.Fatal(err)
			}
			for i, want := range tt.expected {
				if got := s.AllowEvent(); got != want {
					t.Errorf("event %d: AllowEvent() = %t, want %t", i+1, got, want)
				}
			}
		})
	}
}

func TestScheduleStateTransitions(t *testing.T) {
	s, err := New(Config{StartAfterEvents: 2, MaxEvents: 2})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []State{Pending, Pending, Active, Expired, Expired} {
		s.AllowEvent()
		if got := s.State(); got != want {
			t.Errorf("after event %d: State() = %v, want %v", i+1, got, want)
		}
	}
}

func TestScheduleIndependentInstances(t *testing.T) {
	cfg := Config{StartAfterEvents: 1, MaxEvents: 2}
	first, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	for range 3 {
		first.AllowEvent()
	}
	if first.State() != Expired || second.State() != Pending {
		t.Fatalf("states = (%v, %v), want (Expired, Pending)", first.State(), second.State())
	}
	for i, want := range []bool{false, true, true, false} {
		if got := second.AllowEvent(); got != want {
			t.Errorf("second schedule event %d: AllowEvent() = %t, want %t", i+1, got, want)
		}
	}
}
