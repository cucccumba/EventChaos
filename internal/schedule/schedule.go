package schedule

import "time"

type State uint8

const (
	Pending State = iota
	Active
	Expired
)

func (s State) String() string {
	switch s {
	case Pending:
		return "pending"

	case Active:
		return "active"

	case Expired:
		return "expired"

	default:
		return "unknown"
	}
}

type Schedule struct {
	config Config
	state  State

	skipRemaining   uint64
	activeRemaining uint64

	activatesAt time.Time
	expiresAt   time.Time
}

func New(cfg Config, startedAt time.Time) (*Schedule, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	s := &Schedule{
		config:          cfg,
		state:           Active,
		skipRemaining:   cfg.StartAfterEvents,
		activeRemaining: cfg.MaxEvents,
	}

	if cfg.StartAfterEvents > 0 {
		s.state = Pending
		return s, nil
	}

	s.activatesAt = startedAt.Add(cfg.StartAfter)

	if cfg.StartAfter > 0 {
		s.state = Pending
	}

	if cfg.Duration > 0 {
		s.expiresAt = s.activatesAt.Add(cfg.Duration)
	}

	return s, nil
}

func (s *Schedule) State() State {
	return s.state
}

func (s *Schedule) AllowEvent(now time.Time) bool {
	s.Advance(now)

	if s.state == Expired {
		return false
	}

	if s.state == Pending {
		if s.config.StartAfterEvents == 0 {
			return false
		}

		if s.skipRemaining > 0 {
			s.skipRemaining--
			return false
		}

		s.state = Active
		s.activatesAt = now

		if s.config.Duration > 0 {
			s.expiresAt = now.Add(s.config.Duration)
		}
	}

	if s.config.MaxEvents > 0 {
		s.activeRemaining--

		if s.activeRemaining == 0 {
			s.state = Expired
		}
	}

	return true
}

func (s *Schedule) Advance(now time.Time) {
	if s.state == Expired {
		return
	}

	if s.state == Pending {
		if s.config.StartAfterEvents > 0 {
			return
		}

		if now.Before(s.activatesAt) {
			return
		}

		s.state = Active
	}

	if s.config.Duration > 0 && !now.Before(s.expiresAt) {
		s.state = Expired
	}
}

func (s *Schedule) ExpiresAt() (time.Time, bool) {
	if s.state == Expired || s.config.Duration == 0 {
		return time.Time{}, false
	}

	if s.state == Pending && s.config.StartAfterEvents > 0 {
		return time.Time{}, false
	}

	return s.expiresAt, true
}
