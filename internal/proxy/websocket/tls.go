package websocket

import (
	"crypto/tls"
	"fmt"
)

func validateUpstreamTLS(config *tls.Config) error {
	if config == nil {
		return nil
	}

	if config.MinVersion != 0 &&
		config.MinVersion < tls.VersionTLS12 {
		return fmt.Errorf(
			"minimum TLS version must be TLS 1.2 or higher",
		)
	}

	if config.MaxVersion != 0 &&
		config.MaxVersion < tls.VersionTLS12 {
		return fmt.Errorf(
			"maximum TLS version must be TLS 1.2 or higher",
		)
	}

	if config.MinVersion != 0 &&
		config.MaxVersion != 0 &&
		config.MinVersion > config.MaxVersion {
		return fmt.Errorf(
			"minimum TLS version exceeds maximum TLS version",
		)
	}

	return nil
}

// prepareUpstreamTLS creates a TLS configuration with
// secure defaults without modifying the caller's config.
func prepareUpstreamTLS(config *tls.Config) *tls.Config {
	if config == nil {
		return &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	result := config.Clone()

	if result.MinVersion == 0 {
		result.MinVersion = tls.VersionTLS12
	}

	if result.RootCAs != nil {
		result.RootCAs = result.RootCAs.Clone()
	}

	return result
}
