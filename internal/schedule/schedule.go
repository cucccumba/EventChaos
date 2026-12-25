package schedule

type State uint8

const (
	Pending State = iota
	Active
	Expired
)

type Schedule struct {
	config Config
	state  State

	skipRemaining   uint64
	activeRemaining uint64
}

func New(cfg Config) (*Schedule, error) {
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
	}

	return s, nil
}

func (s *Schedule) State() State {
	return s.state
}

func (s *Schedule) AllowEvent() bool {
	if s.state == Expired {
		return false
	}

	if s.state == Pending {
		if s.skipRemaining > 0 {
			s.skipRemaining--
			return false
		}

		s.state = Active
	}

	if s.config.MaxEvents > 0 {
		s.activeRemaining--

		if s.activeRemaining == 0 {
			s.state = Expired
		}
	}

	return true
}
