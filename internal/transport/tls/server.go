package tls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

type ServerOptions struct {
	CertFile          string
	KeyFile           string
	ClientCAFile      string
	RequireClientCert bool
}

func NewServerConfig(
	options ServerOptions,
) (*tls.Config, error) {
	if options.CertFile == "" || options.KeyFile == "" {
		return nil, errors.New(
			"server certificate and key are required",
		)
	}

	if options.RequireClientCert && options.ClientCAFile == "" {
		return nil, errors.New(
			"client CA file is required for mutual TLS",
		)
	}

	if !options.RequireClientCert && options.ClientCAFile != "" {
		return nil, errors.New(
			"client CA file requires client certificate authentication",
		)
	}

	certificate, err := tls.LoadX509KeyPair(
		options.CertFile,
		options.KeyFile,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"load server certificate: %w",
			err,
		)
	}

	config := &tls.Config{
		MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{
			certificate,
		},
		ClientAuth: tls.NoClientCert,
	}

	if options.RequireClientCert {
		clientCAs, err := loadClientCAs(
			options.ClientCAFile,
		)
		if err != nil {
			return nil, err
		}

		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = clientCAs
	}

	return config, nil
}

func loadClientCAs(
	path string,
) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf(
			"read client CA certificate: %w",
			err,
		)
	}

	pool := x509.NewCertPool()

	if !pool.AppendCertsFromPEM(data) {
		return nil, errors.New(
			"no valid certificates found in client CA file",
		)
	}

	return pool, nil
}

func ValidateServerConfig(
	config *tls.Config,
) error {
	if config == nil {
		return nil
	}

	if len(config.Certificates) == 0 {
		return errors.New(
			"server TLS certificate is required",
		)
	}

	for _, certificate := range config.Certificates {
		if len(certificate.Certificate) == 0 ||
			certificate.PrivateKey == nil {
			return errors.New(
				"invalid server TLS certificate",
			)
		}
	}

	switch config.ClientAuth {
	case tls.NoClientCert:
		return nil

	case tls.RequireAndVerifyClientCert:
		if config.ClientCAs == nil {
			return errors.New(
				"client CA pool is required for mutual TLS",
			)
		}

		return nil

	default:
		return errors.New(
			"unsupported TLS client authentication mode",
		)
	}
}
