package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

const envPrefix = "EVENTCHAOS_"

type Config struct {
	ScenarioName string
	Seed         int64

	Source    SourceConfig
	Sink      SinkConfig
	Duplicate DuplicateConfig
	Drop      DropConfig
	Reorder   ReorderConfig
	SyncDelay SyncDelayConfig
}

type SourceConfig struct {
	Type         string
	Path         string
	MaxEventSize int
}

type SinkConfig struct {
	Type string
}

type DuplicateConfig struct {
	Enabled     bool
	Probability float64
}

type DropConfig struct {
	Enabled     bool
	Probability float64
}

type ReorderConfig struct {
	Enabled      bool
	Window       int
	FlushTimeout time.Duration
}

type SyncDelayConfig struct {
	Enabled     bool
	Probability float64
	MinDelay    time.Duration
	MaxDelay    time.Duration
}

func getEnv(key, defaultValue string) string {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue
	}

	return value
}

func getEnvInt(key string, defaultValue int) (int, error) {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue, nil
	}

	result, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf(
			"invalid %s%s: %w", envPrefix, key, err,
		)
	}

	return result, nil
}

func getEnvInt64(key string, defaultValue int64) (int64, error) {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue, nil
	}

	result, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf(
			"invalid %s%s: %w", envPrefix, key, err,
		)
	}

	return result, nil
}

func getEnvFloat64(
	key string,
	defaultValue float64,
) (float64, error) {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue, nil
	}

	result, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf(
			"invalid %s%s: %w", envPrefix, key, err,
		)
	}

	return result, nil
}

func getEnvBool(key string, defaultValue bool) (bool, error) {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue, nil
	}

	result, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf(
			"invalid %s%s: %w", envPrefix, key, err,
		)
	}

	return result, nil
}

func getEnvDuration(
	key string,
	defaultValue time.Duration,
) (time.Duration, error) {
	value, exists := os.LookupEnv(envPrefix + key)
	if !exists {
		return defaultValue, nil
	}

	result, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf(
			"invalid %s%s: %w", envPrefix, key, err,
		)
	}

	return result, nil
}

func Load() (*Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("load .env: %w", err)
		}
	}

	cfg := &Config{
		ScenarioName: getEnv("SCENARIO_NAME", "default"),

		Source: SourceConfig{
			Type: getEnv("SOURCE_TYPE", "jsonl"),
			Path: getEnv("SOURCE_PATH", "examples/events.jsonl"),
		},

		Sink: SinkConfig{
			Type: getEnv("SINK_TYPE", "stdout"),
		},
	}

	var err error

	cfg.Seed, err = getEnvInt64("SEED", 42)
	if err != nil {
		return nil, err
	}

	cfg.Source.MaxEventSize, err = getEnvInt(
		"SOURCE_MAX_EVENT_SIZE", 16*1024*1024,
	)
	if err != nil {
		return nil, err
	}

	cfg.Duplicate.Enabled, err = getEnvBool(
		"DUPLICATE_ENABLED", true,
	)
	if err != nil {
		return nil, err
	}

	cfg.Duplicate.Probability, err = getEnvFloat64(
		"DUPLICATE_PROBABILITY", 0.2,
	)
	if err != nil {
		return nil, err
	}

	cfg.Drop.Enabled, err = getEnvBool(
		"DROP_ENABLED", true,
	)
	if err != nil {
		return nil, err
	}

	cfg.Drop.Probability, err = getEnvFloat64(
		"DROP_PROBABILITY", 0.05,
	)
	if err != nil {
		return nil, err
	}

	cfg.Reorder.Enabled, err = getEnvBool(
		"REORDER_ENABLED", true,
	)
	if err != nil {
		return nil, err
	}

	cfg.Reorder.Window, err = getEnvInt(
		"REORDER_WINDOW", 5,
	)
	if err != nil {
		return nil, err
	}

	cfg.Reorder.FlushTimeout, err = getEnvDuration(
		"REORDER_FLUSH_TIMEOUT", 0,
	)
	if err != nil {
		return nil, err
	}

	cfg.SyncDelay.Enabled, err = getEnvBool(
		"SYNC_DELAY_ENABLED", true,
	)
	if err != nil {
		return nil, err
	}

	cfg.SyncDelay.Probability, err = getEnvFloat64(
		"SYNC_DELAY_PROBABILITY", 0.5,
	)
	if err != nil {
		return nil, err
	}

	cfg.SyncDelay.MinDelay, err = getEnvDuration(
		"SYNC_DELAY_MIN", 100*time.Millisecond,
	)
	if err != nil {
		return nil, err
	}

	cfg.SyncDelay.MaxDelay, err = getEnvDuration(
		"SYNC_DELAY_MAX", 500*time.Millisecond,
	)
	if err != nil {
		return nil, err
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Source.Type != "jsonl" {
		return fmt.Errorf(
			"unsupported source type: %s",
			c.Source.Type,
		)
	}

	if c.Source.Path == "" {
		return errors.New("source path is required")
	}

	if c.Source.MaxEventSize <= 0 {
		return errors.New(
			"source max event size must be positive",
		)
	}

	if c.Sink.Type != "stdout" {
		return fmt.Errorf(
			"unsupported sink type: %s",
			c.Sink.Type,
		)
	}

	if err := validateProbability(
		"duplicate", c.Duplicate.Probability,
	); err != nil {
		return err
	}

	if err := validateProbability(
		"drop", c.Drop.Probability,
	); err != nil {
		return err
	}

	if err := validateWindow("reorder", c.Reorder.Window); err != nil {
		return err
	}

	if c.Reorder.FlushTimeout < 0 {
		return errors.New(
			"reorder flush timeout must not be negative",
		)
	}

	if err := validateProbability(
		"sync_delay", c.SyncDelay.Probability,
	); err != nil {
		return err
	}

	if err := validateMinMaxDuration(
		"sync_delay", c.SyncDelay.MinDelay, c.SyncDelay.MaxDelay,
	); err != nil {
		return err
	}

	return nil
}

func validateProbability(name string, value float64) error {
	if math.IsNaN(value) || value < 0 || value > 1 {
		return fmt.Errorf(
			"%s probability must be between 0 and 1",
			name,
		)
	}

	return nil
}

func validateWindow(name string, value int) error {
	if value < 2 {
		return fmt.Errorf(
			"%s window must be at least 2",
			name,
		)
	}
	return nil
}

func validateMinMaxDuration(name string, minDuration time.Duration, maxDuration time.Duration) error {
	if minDuration < 0 {
		return fmt.Errorf(
			"%s minimum duration must not be negative",
			name,
		)
	}

	if maxDuration < 0 {
		return fmt.Errorf(
			"%s maximum duration must not be negative",
			name,
		)
	}

	if minDuration > maxDuration {
		return fmt.Errorf(
			"%s Min Duration cannot be more than Max Duration",
			name,
		)
	}

	return nil
}
