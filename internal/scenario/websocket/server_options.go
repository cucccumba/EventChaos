package websocket

import (
	"github.com/cucccumba/eventchaos/internal/scenario/params"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func parseServerOptions(
	parameters map[string]any,
	defaults transport.ServerOptions,
	extraKeys ...string,
) (transport.ServerOptions, error) {
	cfg := defaults
	keys := []string{
		"listen_address", "path", "accept_timeout", "write_timeout",
		"read_header_timeout", "origin_patterns", "tls",
	}
	if err := params.ValidateParams(parameters, append(keys, extraKeys...)...); err != nil {
		return cfg, err
	}

	var err error
	cfg.ListenAddress, err = params.StringParam(
		parameters,
		"listen_address",
		defaults.ListenAddress,
	)
	if err != nil {
		return cfg, err
	}

	cfg.Path, err = params.StringParam(
		parameters,
		"path",
		defaults.Path,
	)
	if err != nil {
		return cfg, err
	}

	cfg.AcceptTimeout, err = params.DurationParam(
		parameters,
		"accept_timeout",
		defaults.AcceptTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.WriteTimeout, err = params.DurationParam(
		parameters,
		"write_timeout",
		defaults.WriteTimeout,
	)
	if err != nil {
		return cfg, err
	}

	cfg.ReadHeaderTimeout, err = params.DurationParam(
		parameters,
		"read_header_timeout",
		defaults.ReadHeaderTimeout,
	)
	if err != nil {
		return cfg, err
	}

	if _, ok := parameters["origin_patterns"]; ok {
		cfg.OriginPatterns, err = params.StringListParam(parameters, "origin_patterns")
	}
	return cfg, err
}
