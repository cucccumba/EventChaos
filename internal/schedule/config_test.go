package schedule

import (
	"testing"
	"time"
)

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		config  Config
		wantErr bool
	}{
		{name: "empty config"},
		{name: "event-based start", config: Config{StartAfterEvents: 100}},
		{name: "time-based start", config: Config{StartAfter: 10 * time.Second}},
		{name: "negative start", config: Config{StartAfter: -time.Second}, wantErr: true},
		{name: "negative duration", config: Config{Duration: -time.Second}, wantErr: true},
		{
			name:    "conflicting start conditions",
			config:  Config{StartAfter: 10 * time.Second, StartAfterEvents: 100},
			wantErr: true,
		},
		{name: "combined end conditions", config: Config{Duration: 30 * time.Second, MaxEvents: 50}},
		{name: "immediate activation", config: Config{MaxEvents: 50}},
		{name: "unlimited active window", config: Config{StartAfterEvents: 100}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.config.Validate(); (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
