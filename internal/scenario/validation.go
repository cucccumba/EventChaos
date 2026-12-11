package scenario

import (
	"errors"
	"fmt"
	"strings"
	"time"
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

	source, err := validateSource(s.Source)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}

	sink, err := validateSink(s.Sink)
	if err != nil {
		return nil, fmt.Errorf("sink: %w", err)
	}

	transforms := make(
		[]TransformerConfig,
		0,
		len(s.Transforms),
	)

	for i, component := range s.Transforms {
		transform, err := validateTransformer(component)
		if err != nil {
			return nil, fmt.Errorf(
				"transforms[%d] (%s): %w",
				i,
				component.Type,
				err,
			)
		}

		transforms = append(transforms, transform)
	}

	return &ValidatedScenario{
		Version:     s.Version,
		Name:        s.Name,
		Description: s.Description,
		Seed:        seed,
		Source:      source,
		Transforms:  transforms,
		Sink:        sink,
	}, nil
}

func validateSource(
	component ComponentConfig,
) (SourceConfig, error) {
	switch component.Type {
	case "jsonl":
		return validateJSONLSource(component.Params)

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
	params map[string]any,
) (SourceConfig, error) {
	if err := validateParams(
		params,
		"path",
		"max_event_size",
	); err != nil {
		return nil, err
	}

	path, err := stringParam(params, "path", "")
	if err != nil {
		return nil, err
	}

	if strings.TrimSpace(path) == "" {
		return nil, errors.New("path is required")
	}

	maxEventSize, err := intParam(
		params,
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
		if err := validateParams(component.Params); err != nil {
			return nil, err
		}

		return StdoutSinkConfig{}, nil

	case "":
		return nil, errors.New("sink type is required")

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
	params map[string]any,
) (TransformerConfig, error) {
	if err := validateParams(
		params, "probability",
	); err != nil {
		return nil, err
	}

	probability, err := probabilityParam(params, 0.2)
	if err != nil {
		return nil, err
	}

	return DuplicateConfig{
		Probability: probability,
	}, nil
}

func validateDrop(
	params map[string]any,
) (TransformerConfig, error) {
	if err := validateParams(
		params, "probability",
	); err != nil {
		return nil, err
	}

	probability, err := probabilityParam(params, 0.05)
	if err != nil {
		return nil, err
	}

	return DropConfig{
		Probability: probability,
	}, nil
}

func validateReorder(
	params map[string]any,
) (TransformerConfig, error) {
	if err := validateParams(
		params, "window",
	); err != nil {
		return nil, err
	}

	window, err := intParam(params, "window", 5)
	if err != nil {
		return nil, err
	}

	if window < 2 {
		return nil, errors.New(
			"window must be at least 2",
		)
	}

	return ReorderConfig{
		Window: window,
	}, nil
}

func validateSyncDelay(
	params map[string]any,
) (TransformerConfig, error) {
	if err := validateParams(
		params,
		"probability",
		"min_delay",
		"max_delay",
	); err != nil {
		return nil, err
	}

	probability, err := probabilityParam(params, 0.5)
	if err != nil {
		return nil, err
	}

	minDelay, err := durationParam(
		params,
		"min_delay",
		100*time.Millisecond,
	)
	if err != nil {
		return nil, err
	}

	maxDelay, err := durationParam(
		params,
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
