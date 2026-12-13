package tls

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

type ServerConfig struct {
	CertFile          string
	KeyFile           string
	ClientCAFile      string
	RequireClientCert bool
}

func ValidateServer(
	parameters map[string]any,
) (ServerConfig, error) {
	var cfg ServerConfig

	if err := params.ValidateParams(
		parameters,
		"cert_file",
		"key_file",
		"client_ca_file",
		"require_client_cert",
	); err != nil {
		return cfg, err
	}

	var err error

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

	cfg.ClientCAFile, err = params.StringParam(
		parameters, "client_ca_file", "",
	)
	if err != nil {
		return cfg, err
	}

	cfg.RequireClientCert, err = params.BoolParam(
		parameters, "require_client_cert", false,
	)
	if err != nil {
		return cfg, err
	}

	return cfg, cfg.Validate()
}

func (c ServerConfig) Validate() error {
	fields := []struct {
		name  string
		value string
	}{
		{"cert_file", c.CertFile},
		{"key_file", c.KeyFile},
		{"client_ca_file", c.ClientCAFile},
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

	if c.CertFile == "" || c.KeyFile == "" {
		return errors.New(
			"cert_file and key_file are required",
		)
	}

	if c.RequireClientCert && c.ClientCAFile == "" {
		return errors.New(
			"client_ca_file is required for mutual TLS",
		)
	}

	if !c.RequireClientCert && c.ClientCAFile != "" {
		return errors.New(
			"client_ca_file requires require_client_cert",
		)
	}

	return nil
}
