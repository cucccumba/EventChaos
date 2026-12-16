package report

type ProxyExecutionStats struct {
	DurationMs int64 `json:"duration_ms"`

	SessionStarted    bool  `json:"session_started"`
	SessionDurationMs int64 `json:"session_duration_ms"`

	DownstreamToUpstream DirectionExecutionStats `json:"downstream_to_upstream"`
	UpstreamToDownstream DirectionExecutionStats `json:"upstream_to_downstream"`

	Termination TerminationReport `json:"termination"`
}

type DirectionExecutionStats struct {
	Seed int64 `json:"seed"`

	ExecutionStats

	DurationMs int64 `json:"duration_ms"`

	DiscardedReadEvents uint64 `json:"discarded_read_events"`
	DiscardedReadBytes  int64  `json:"discarded_read_bytes"`
}

type TerminationReport struct {
	Phase     string `json:"phase,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Direction string `json:"direction,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	Operation string `json:"operation,omitempty"`

	CloseCode *int `json:"close_code,omitempty"`
}
