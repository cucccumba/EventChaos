package factory

import (
	"crypto/tls"

	tlsconfig "github.com/cucccumba/eventchaos/internal/scenario/tls"
	tlstransport "github.com/cucccumba/eventchaos/internal/transport/tls"
)

func buildClientTLS(
	cfg *tlsconfig.Config,
) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return tlstransport.NewConfig(
		tlstransport.Options{
			CAFile:             cfg.CAFile,
			CertFile:           cfg.CertFile,
			KeyFile:            cfg.KeyFile,
			ServerName:         cfg.ServerName,
			InsecureSkipVerify: cfg.InsecureSkipVerify,
		},
	)
}

func buildServerTLS(
	cfg *tlsconfig.ServerConfig,
) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return tlstransport.NewServerConfig(
		tlstransport.ServerOptions{
			CertFile:          cfg.CertFile,
			KeyFile:           cfg.KeyFile,
			ClientCAFile:      cfg.ClientCAFile,
			RequireClientCert: cfg.RequireClientCert,
		},
	)
}
