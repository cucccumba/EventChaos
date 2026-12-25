package report

import "time"

const CurrentVersion = 1

type Status string

const (
	StatusSuccess  Status = "success"
	StatusFailed   Status = "failed"
	StatusCanceled Status = "canceled"
	StatusTimeout  Status = "timeout"
)

type ExecutionReport struct {
	Version int `json:"version"`

	Scenario string `json:"scenario,omitempty"`
	Seed     *int64 `json:"seed,omitempty"`

	Mode string `json:"mode,omitempty"`

	Status            Status `json:"status"`
	TerminationReason string `json:"termination_reason"`

	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	DurationMs int64     `json:"duration_ms"`

	Error *ExecutionError `json:"error,omitempty"`

	Stats      *ExecutionStats      `json:"stats,omitempty"`
	ProxyStats *ProxyExecutionStats `json:"proxy_stats,omitempty"`
}

type ExecutionError struct {
	Code string `json:"code"`
}

type ExecutionStats struct {
	InputEvents     uint64 `json:"input_events"`
	PublishedEvents uint64 `json:"published_events"`

	Transformers []TransformerStats `json:"transformers"`
}

type TransformerStats struct {
	Index int    `json:"index"`
	Name  string `json:"name"`

	InputEvents  uint64 `json:"input_events"`
	OutputEvents uint64 `json:"output_events"`

	AddedEvents     uint64 `json:"added_events"`
	RemovedEvents   uint64 `json:"removed_events"`
	BufferedEvents  uint64 `json:"buffered_events"`
	ReorderedEvents uint64 `json:"reordered_events"`
	DelayedEvents   uint64 `json:"delayed_events"`

	ApplyErrors uint64 `json:"apply_errors"`
	FlushErrors uint64 `json:"flush_errors"`

	Conditional   bool   `json:"conditional"`
	MatchedEvents uint64 `json:"matched_events"`
	SkippedEvents uint64 `json:"skipped_events"`

	Scheduled             bool   `json:"scheduled"`
	ScheduleState         string `json:"schedule_state"`
	ScheduleAllowedEvents uint64 `json:"schedule_allowed_events"`
	ScheduleSkippedEvents uint64 `json:"schedule_skipped_events"`
}
