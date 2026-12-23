package scenario

import (
	"errors"
	"fmt"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
	ws "github.com/cucccumba/eventchaos/internal/scenario/websocket"
)

func (s *Scenario) validateProxyMode(
	result *ValidatedScenario,
) error {
	if s.Source.Type != "" ||
		s.Source.Params != nil ||
		s.Sink.Type != "" ||
		s.Sink.Params != nil ||
		s.Transforms != nil {
		return errors.New(
			"proxy cannot be combined with source, transforms or sink",
		)
	}

	proxy, err := validateProxy(*s.Proxy)
	if err != nil {
		return fmt.Errorf("proxy: %w", err)
	}

	result.Proxy = proxy

	return nil
}

func validateProxy(
	component ComponentConfig,
) (ProxyConfig, error) {
	switch component.Type {
	case "websocket":
		return validateWebSocketProxy(
			component.Params,
		)

	case "":
		return nil, errors.New(
			"proxy type is required",
		)

	default:
		return nil, fmt.Errorf(
			"unsupported proxy type: %s",
			component.Type,
		)
	}
}

func validateWebSocketProxy(
	parameters map[string]any,
) (ProxyConfig, error) {
	if err := params.ValidateParams(
		parameters,
		"upstream",
		"downstream",
		"drain_timeout",
		"downstream_to_upstream",
		"upstream_to_downstream",
	); err != nil {
		return nil, err
	}

	transportConfig, err := ws.ValidateProxy(
		parameters,
	)
	if err != nil {
		return nil, err
	}

	requests, err := validateProxyDirection(
		parameters,
		"downstream_to_upstream",
	)
	if err != nil {
		return nil, err
	}

	responses, err := validateProxyDirection(
		parameters,
		"upstream_to_downstream",
	)
	if err != nil {
		return nil, err
	}

	return WebSocketProxyConfig{
		ProxyConfig: transportConfig,

		DownstreamToUpstream: requests,
		UpstreamToDownstream: responses,
	}, nil
}

func validateProxyDirection(
	parameters map[string]any,
	name string,
) (ProxyDirectionConfig, error) {
	var cfg ProxyDirectionConfig

	raw, err := params.MapParam(
		parameters,
		name,
	)
	if err != nil {
		return cfg, err
	}

	if err := params.ValidateParams(
		raw,
		"transforms",
	); err != nil {
		return cfg, fmt.Errorf("%s: %w", name, err)
	}

	items, err := params.ListParam(
		raw,
		"transforms",
	)
	if err != nil {
		return cfg, fmt.Errorf("%s: %w", name, err)
	}

	components := make(
		[]ComponentConfig,
		0,
		len(items),
	)

	for i, item := range items {
		component, err := parseComponent(item)
		if err != nil {
			return cfg, fmt.Errorf(
				"%s.transforms[%d]: %w",
				name,
				i,
				err,
			)
		}

		components = append(components, component)
	}

	cfg.Transforms, err = validateTransformerSteps(
		components,
	)
	if err != nil {
		return cfg, fmt.Errorf(
			"%s.transforms: %w",
			name,
			err,
		)
	}

	return cfg, nil
}

func parseComponent(
	value any,
) (ComponentConfig, error) {
	raw, ok := value.(map[string]any)
	if !ok {
		return ComponentConfig{}, errors.New(
			"component must be a mapping",
		)
	}

	componentType, err := params.StringParam(
		raw,
		"type",
		"",
	)
	if err != nil {
		return ComponentConfig{}, err
	}

	parameters := make(map[string]any, len(raw))

	for key, value := range raw {
		if key != "type" {
			parameters[key] = value
		}
	}

	return ComponentConfig{
		Type:   componentType,
		Params: parameters,
	}, nil
}
