package websocket

import (
	"fmt"
	"math"
	"time"
)

const (
	DefaultWebSocketMaxMessageSize int64 = 16 * 1024 * 1024

	DefaultWebSocketConnectTimeout = 10 * time.Second

	DefaultWebSocketInitializationTimeout = 30 * time.Second

	DefaultReconnectInitialDelay = time.Second
	DefaultReconnectMaxDelay     = 30 * time.Second
	DefaultReconnectMaxAttempts  = 0
	DefaultReconnectJitter       = 0.0
)

type SourceConfig struct {
	URL            string
	MaxMessageSize int64
	Headers        map[string]string

	ConnectTimeout        time.Duration
	InitializationTimeout time.Duration

	Reconnect ReconnectConfig
}

type ReconnectConfig struct {
	Enabled      bool
	InitialDelay time.Duration
	MaxDelay     time.Duration
	MaxAttempts  int
	Jitter       float64
}

func (SourceConfig) sourceConfig() {}

func stringMapParam(
	params map[string]any,
	key string,
) (map[string]string, error) {
	value, exists := params[key]
	if !exists {
		return nil, nil
	}

	raw, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf(
			"%s must be a mapping",
			key,
		)
	}

	result := make(map[string]string, len(raw))

	for name, value := range raw {
		str, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf(
				"%s values must be strings",
				key,
			)
		}

		result[name] = str
	}

	return result, nil
}

func int64Param(
	params map[string]any,
	key string,
	defaultValue int64,
) (int64, error) {
	value, exists := params[key]
	if !exists {
		return defaultValue, nil
	}

	switch v := value.(type) {
	case int:
		return int64(v), nil

	case int64:
		return v, nil

	case uint64:
		if v <= math.MaxInt64 {
			return int64(v), nil
		}
	}

	return 0, fmt.Errorf(
		"%s must be a valid int64",
		key,
	)
}
