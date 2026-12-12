package tls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

type Options struct {
	CAFile             string
	CertFile           string
	KeyFile            string
	ServerName         string
	InsecureSkipVerify bool
}

func NewConfig(
	options Options,
) (*tls.Config, error) {
	if (options.CertFile == "") !=
		(options.KeyFile == "") {
		return nil, errors.New(
			"certificate and key must be specified together",
		)
	}

	config := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         options.ServerName,
		InsecureSkipVerify: options.InsecureSkipVerify,
	}

	if options.CAFile != "" {
		roots, err := loadRootCAs(options.CAFile)
		if err != nil {
			return nil, err
		}

		config.RootCAs = roots
	}

	if options.CertFile != "" {
		certificate, err := tls.LoadX509KeyPair(
			options.CertFile,
			options.KeyFile,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"load client certificate: %w",
				err,
			)
		}

		config.Certificates = []tls.Certificate{
			certificate,
		}
	}

	return config, nil
}

func loadRootCAs(
	path string,
) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf(
			"read CA certificate: %w",
			err,
		)
	}

	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf(
			"load system certificates: %w",
			err,
		)
	}

	if roots == nil {
		roots = x509.NewCertPool()
	}

	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New(
			"no valid certificates found in CA file",
		)
	}

	return roots, nil
}
