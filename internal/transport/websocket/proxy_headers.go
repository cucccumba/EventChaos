package websocket

import (
	"fmt"
	"net/http"
	"strings"
)

func IsReservedHeader(name string) bool {
	name = strings.ToLower(name)

	if strings.HasPrefix(name, "sec-websocket-") {
		return true
	}

	switch name {
	case "host",
		"connection",
		"upgrade",
		"content-length",
		"transfer-encoding",
		"keep-alive",
		"te",
		"trailer",
		"proxy-connection",
		"proxy-authorization",
		"proxy-authenticate":
		return true
	}

	return false
}

func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}

	for i := 0; i < len(name); i++ {
		c := name[i]

		switch {
		case c >= 'a' && c <= 'z':
		case c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9':

		case strings.ContainsRune(
			"!#$%&'*+-.^_`|~",
			rune(c),
		):

		default:
			return false
		}
	}

	return true
}

func isValidHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]

		if c == '\t' {
			continue
		}

		if c < 32 || c == 127 {
			return false
		}
	}

	return true
}

func ValidateProxyStaticHeaders(headers map[string]string) error {
	values := make(http.Header, len(headers))
	for name, value := range headers {
		// Preserve case variants so validation can detect duplicate names.
		values[name] = []string{value}
	}
	return ValidateProxyHeaders(values)
}

func ValidateProxyHeaders(headers http.Header) error {
	seen := make(map[string]struct{}, len(headers))

	for name, values := range headers {
		if !isValidHeaderName(name) {
			return fmt.Errorf(
				"invalid HTTP header name",
			)
		}

		if IsReservedHeader(name) {
			return fmt.Errorf(
				"reserved HTTP header: %s",
				name,
			)
		}

		canonical := http.CanonicalHeaderKey(name)

		if _, exists := seen[canonical]; exists {
			return fmt.Errorf(
				"duplicate HTTP header: %s",
				canonical,
			)
		}

		seen[canonical] = struct{}{}

		for _, value := range values {
			if !isValidHeaderValue(value) {
				return fmt.Errorf(
					"invalid value for HTTP header %s",
					canonical,
				)
			}
		}
	}

	return nil
}

func validateForwardHeaders(names []string) error {
	seen := make(map[string]struct{}, len(names))

	for _, name := range names {
		if name == "*" {
			return fmt.Errorf("wildcard is not allowed in forwarded HTTP headers")
		}

		if !isValidHeaderName(name) {
			return fmt.Errorf(
				"invalid forwarded HTTP header name",
			)
		}

		if IsReservedHeader(name) {
			return fmt.Errorf(
				"reserved forwarded HTTP header: %s",
				name,
			)
		}

		canonical := http.CanonicalHeaderKey(name)

		if _, exists := seen[canonical]; exists {
			return fmt.Errorf(
				"duplicate forwarded HTTP header: %s",
				canonical,
			)
		}

		seen[canonical] = struct{}{}
	}

	return nil
}

func validateSubprotocols(protocols []string) error {
	seen := make(map[string]struct{}, len(protocols))

	for i, protocol := range protocols {
		if !isValidHeaderName(protocol) {
			return fmt.Errorf(
				"invalid subprotocol at index %d",
				i,
			)
		}

		if _, exists := seen[protocol]; exists {
			return fmt.Errorf(
				"duplicate subprotocol at index %d",
				i,
			)
		}

		seen[protocol] = struct{}{}
	}

	return nil
}
