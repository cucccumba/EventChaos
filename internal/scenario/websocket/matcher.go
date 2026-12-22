package websocket

import (
	"maps"

	matchconfig "github.com/cucccumba/eventchaos/internal/scenario/matcher"
	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

type ResponseMatcherConfig struct {
	SuccessMatcher matchconfig.PayloadMatcherConfig
	RejectMatcher  matchconfig.PayloadMatcherConfig
}

func validateResponseMatcher(
	parameters map[string]any,
) (*ResponseMatcherConfig, error) {
	matcherType, err := params.StringParam(
		parameters,
		"type",
		"",
	)
	if err != nil {
		return nil, err
	}

	var reject matchconfig.PayloadMatcherConfig

	successParams := parameters

	if matcherType == "json" {
		successParams = maps.Clone(parameters)
		delete(successParams, "reject")
	}

	success, err := matchconfig.ValidatePayloadMatcher(
		successParams,
	)
	if err != nil {
		return nil, err
	}

	if matcherType == "json" {
		conditions, err :=
			matchconfig.ValidateJSONConditions(
				parameters,
				"reject",
			)
		if err != nil {
			return nil, err
		}

		if len(conditions) > 0 {
			reject = matchconfig.JSONMatcherConfig{
				Conditions: conditions,
			}
		}
	}

	return &ResponseMatcherConfig{
		SuccessMatcher: success,
		RejectMatcher:  reject,
	}, nil
}
