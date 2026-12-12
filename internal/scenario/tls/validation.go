package tls

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

func Validate(
	parameters map[string]any,
) (Config, error) {
	var cfg Config

	if err := params.ValidateParams(
		parameters,
		"ca_file",
		"cert_file",
		"key_file",
		"server_name",
		"insecure_skip_verify",
	); err != nil {
		return cfg, err
	}

	var err error

	cfg.CAFile, err = params.StringParam(
		parameters, "ca_file", "",
	)
	if err != nil {
		return cfg, err
	}

	cfg.CertFile, err = params.StringParam(
		parameters, "cert_file", "",
	)
	if err != nil {
		return cfg, err
	}

	cfg.KeyFile, err = params.StringParam(
		parameters, "key_file", "",
	)
	if err != nil {
		return cfg, err
	}

	cfg.ServerName, err = params.StringParam(
		parameters, "server_name", "",
	)
	if err != nil {
		return cfg, err
	}

	cfg.InsecureSkipVerify, err = params.BoolParam(
		parameters,
		"insecure_skip_verify",
		false,
	)
	if err != nil {
		return cfg, err
	}

	return cfg, cfg.Validate()
}

func (c Config) Validate() error {
	fields := []struct {
		name  string
		value string
	}{
		{"ca_file", c.CAFile},
		{"cert_file", c.CertFile},
		{"key_file", c.KeyFile},
		{"server_name", c.ServerName},
	}

	for _, field := range fields {
		if field.value != "" &&
			strings.TrimSpace(field.value) == "" {
			return fmt.Errorf(
				"%s must not contain only whitespace",
				field.name,
			)
		}
	}

	if (c.CertFile == "") != (c.KeyFile == "") {
		return errors.New(
			"cert_file and key_file must be specified together",
		)
	}

	return nil
}
