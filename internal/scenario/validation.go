package scenario

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	"github.com/cucccumba/eventchaos/internal/scenario/params"
	ws "github.com/cucccumba/eventchaos/internal/scenario/websocket"
)

const DefaultSeed int64 = 42
const DefaultMaxEventSize = 16 * 1024 * 1024

func (s *Scenario) Validate() (*ValidatedScenario, error) {
	if s == nil {
		return nil, errors.New("scenario is nil")
	}

	if s.Version != CurrentVersion {
		return nil, fmt.Errorf(
			"unsupported scenario version: %d",
			s.Version,
		)
	}

	if strings.TrimSpace(s.Name) == "" {
		return nil, errors.New(
			"scenario name is required",
		)
	}

	seed := DefaultSeed

	if s.Seed != nil {
		seed = *s.Seed
	}

	result := &ValidatedScenario{
		Version:     s.Version,
		Name:        s.Name,
		Description: s.Description,
		Seed:        seed,
	}
	if s.Limits.MaxInputEvents != nil {
		if *s.Limits.MaxInputEvents <= 0 {
			return nil, errors.New(
				"max_input_events must be positive",
			)
		}
		result.MaxInputEvents = uint64(*s.Limits.MaxInputEvents)
	}
	if s.Limits.MaxPublishedEvents != nil {
		if *s.Limits.MaxPublishedEvents <= 0 {
			return nil, errors.New(
				"max_published_events must be positive",
			)
		}
		result.MaxPublishedEvents = uint64(*s.Limits.MaxPublishedEvents)
	}
	if s.Limits.MaxDuration != nil {
		if *s.Limits.MaxDuration <= 0 {
			return nil, errors.New(
				"max_duration must be positive",
			)
		}
		result.MaxDuration = *s.Limits.MaxDuration
	}

	if s.Proxy != nil {
		if err := s.validateProxyMode(result); err != nil {
			return nil, err
		}
	} else {
		if err := s.validateStreamingMode(result); err != nil {
			return nil, err
		}
	}

	return result, nil
}

func (s *Scenario) validateStreamingMode(
	result *ValidatedScenario,
) error {
	source, err := validateSource(s.Source)
	if err != nil {
		return fmt.Errorf("source: %w", err)
	}

	sink, err := validateSink(s.Sink)
	if err != nil {
		return fmt.Errorf("sink: %w", err)
	}

	transforms, err := validateTransformers(
		s.Transforms,
	)
	if err != nil {
		return fmt.Errorf("transforms: %w", err)
	}

	result.Source = source
	result.Sink = sink
	result.Transforms = transforms

	return nil
}

func validateTransformers(
	components []ComponentConfig,
) ([]TransformerConfig, error) {
	result := make(
		[]TransformerConfig,
		0,
		len(components),
	)

	for i, component := range components {
		transformer, err := validateTransformer(
			component,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"[%d] (%s): %w",
				i,
				component.Type,
				err,
			)
		}

		result = append(result, transformer)
	}

	return result, nil
}

func validateSource(
	component ComponentConfig,
) (SourceConfig, error) {
	switch component.Type {
	case "jsonl":
		return validateJSONLSource(component.Params)
	case "websocket":
		cfg, err := ws.ValidateSource(
			component.Params,
		)
		if err != nil {
			return nil, err
		}

		return WebSocketSourceConfig{
			SourceConfig: cfg,
		}, nil

	case "":
		return nil, errors.New("source type is required")

	default:
		return nil, fmt.Errorf(
			"unsupported source type: %s",
			component.Type,
		)
	}
}

func validateJSONLSource(
	parameters map[string]any,
) (SourceConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"path",
		"max_event_size",
	); err != nil {
		return nil, err
	}

	path, err := params.StringParam(parameters, "path", "")
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(path) == "" {
		return nil, errors.New("path is required")
	}

	maxEventSize, err := params.IntParam(
		parameters,
		"max_event_size",
		DefaultMaxEventSize,
	)
	if err != nil {
		return nil, err
	}

	if maxEventSize <= 0 {
		return nil, errors.New(
			"max_event_size must be positive",
		)
	}

	return JSONLSourceConfig{
		Path:         path,
		MaxEventSize: maxEventSize,
	}, nil
}

func validateSink(
	component ComponentConfig,
) (SinkConfig, error) {
	switch component.Type {
	case "stdout":
		if err := params.ValidateParams(
			component.Params,
		); err != nil {
			return nil, err
		}

		return StdoutSinkConfig{}, nil

	case "websocket":
		cfg, err := ws.ValidateSink(
			component.Params,
		)
		if err != nil {
			return nil, err
		}

		return WebSocketSinkConfig{
			SinkConfig: cfg,
		}, nil

	case "":
		return nil, errors.New(
			"sink type is required",
		)

	default:
		return nil, fmt.Errorf(
			"unsupported sink type: %s",
			component.Type,
		)
	}
}

func validateTransformer(
	component ComponentConfig,
) (TransformerConfig, error) {
	switch component.Type {
	case "duplicate":
		return validateDuplicate(component.Params)

	case "drop":
		return validateDrop(component.Params)

	case "reorder":
		return validateReorder(component.Params)

	case "sync_delay":
		return validateSyncDelay(component.Params)

	case "":
		return nil, errors.New(
			"transformer type is required",
		)

	default:
		return nil, fmt.Errorf(
			"unsupported transformer type: %s",
			component.Type,
		)
	}
}

func validateDuplicate(
	parameters map[string]any,
) (TransformerConfig, error) {
	if err := params.ValidateParams(
		parameters, "probability",
	); err != nil {
		return nil, err
	}

	probability, err := params.ProbabilityParam(parameters, 0.2)
	if err != nil {
		return nil, err
	}

	return DuplicateConfig{
		Probability: probability,
	}, nil
}

func validateDrop(
	parameters map[string]any,
) (TransformerConfig, error) {
	if err := params.ValidateParams(
		parameters, "probability",
	); err != nil {
		return nil, err
	}

	probability, err := params.ProbabilityParam(parameters, 0.05)
	if err != nil {
		return nil, err
	}

	return DropConfig{
		Probability: probability,
	}, nil
}

func validateReorder(
	parameters map[string]any,
) (TransformerConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"window",
		"flush_timeout",
	); err != nil {
		return nil, err
	}

	flushTimeout, err := params.DurationParam(
		parameters,
		"flush_timeout",
		0,
	)
	if err != nil {
		return nil, err
	}

	if flushTimeout < 0 {
		return nil, errors.New(
			"flush_timeout cannot be negative",
		)
	}

	window, err := params.IntParam(parameters, "window", 5)
	if err != nil {
		return nil, err
	}

	if window < 2 {
		return nil, errors.New(
			"window must be at least 2",
		)
	}

	return ReorderConfig{
		Window:       window,
		FlushTimeout: flushTimeout,
	}, nil
}

func validateSyncDelay(
	parameters map[string]any,
) (TransformerConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"probability",
		"min_delay",
		"max_delay",
	); err != nil {
		return nil, err
	}

	probability, err := params.ProbabilityParam(parameters, 0.5)
	if err != nil {
		return nil, err
	}

	minDelay, err := params.DurationParam(
		parameters,
		"min_delay",
		100*time.Millisecond,
	)
	if err != nil {
		return nil, err
	}

	maxDelay, err := params.DurationParam(
		parameters,
		"max_delay",
		500*time.Millisecond,
	)
	if err != nil {
		return nil, err
	}

	if minDelay < 0 {
		return nil, errors.New(
			"min_delay must not be negative",
		)
	}

	if maxDelay < minDelay {
		return nil, errors.New(
			"max_delay must not be less than min_delay",
		)
	}

	return SyncDelayConfig{
		Probability: probability,
		MinDelay:    minDelay,
		MaxDelay:    maxDelay,
	}, nil
}

func validateTransformerStep(
	component ComponentConfig,
) (TransformerStepConfig, error) {
	var cfg TransformerStepConfig

	parameters := maps.Clone(component.Params)

	rawMatcher, err := params.MapParam(
		parameters,
		"when",
	)
	if err != nil {
		return cfg, err
	}

	delete(parameters, "when")

	cfg.Transformer, err = validateTransformer(
		ComponentConfig{
			Type:   component.Type,
			Params: parameters,
		},
	)
	if err != nil {
		return cfg, err
	}

	if rawMatcher != nil {
		cfg.Matcher, err =
			matchconfig.ValidateEventMatcher(
				rawMatcher,
			)

		if err != nil {
			return cfg, fmt.Errorf("when: %w", err)
		}
	}

	return cfg, nil
}

func validateTransformerSteps(
	components []ComponentConfig,
) ([]TransformerStepConfig, error) {
	result := make(
		[]TransformerStepConfig,
		0,
		len(components),
	)

	for i, component := range components {
		step, err := validateTransformerStep(
			component,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"[%d] (%s): %w",
				i,
				component.Type,
				err,
			)
		}

		result = append(result, step)
	}

	return result, nil
}
