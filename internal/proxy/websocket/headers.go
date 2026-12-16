package websocket

import (
	"fmt"
	"net/http"
	"strings"
)

func isReservedHeader(name string) bool {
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

func validateHeaders(headers http.Header) error {
	seen := make(map[string]struct{}, len(headers))

	for name, values := range headers {
		if !isValidHeaderName(name) {
			return fmt.Errorf(
				"invalid HTTP header name",
			)
		}

		if isReservedHeader(name) {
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

func cloneHeaders(headers http.Header) http.Header {
	if headers == nil {
		return nil
	}

	result := make(http.Header, len(headers))

	for name, values := range headers {
		canonical := http.CanonicalHeaderKey(name)

		result[canonical] =
			append([]string(nil), values...)
	}

	return result
}

func cloneForwardHeaders(names []string) []string {
	if names == nil {
		return nil
	}

	result := make([]string, len(names))

	for i, name := range names {
		result[i] = http.CanonicalHeaderKey(name)
	}

	return result
}

func connectionHeaderTokens(
	headers http.Header,
) map[string]struct{} {
	result := make(map[string]struct{})

	for _, value := range headers.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			token = strings.TrimSpace(token)

			if token == "" {
				continue
			}

			result[http.CanonicalHeaderKey(token)] =
				struct{}{}
		}
	}

	return result
}

func extractForwardedHeaders(
	headers http.Header,
	allowed []string,
) http.Header {
	if len(allowed) == 0 {
		return nil
	}

	connectionTokens := connectionHeaderTokens(
		headers,
	)

	result := make(http.Header)

	for _, name := range allowed {
		if isReservedHeader(name) {
			continue
		}

		if _, exists := connectionTokens[name]; exists {
			continue
		}

		values := headers.Values(name)

		if len(values) == 0 {
			continue
		}

		result[name] = append([]string(nil), values...)
	}

	return result
}

func mergeUpstreamHeaders(
	staticHeaders http.Header,
	forwardedHeaders http.Header,
) http.Header {
	result := cloneHeaders(forwardedHeaders)

	if result == nil {
		result = make(http.Header)
	}

	for name, values := range staticHeaders {
		canonical := http.CanonicalHeaderKey(name)

		result[canonical] =
			append([]string(nil), values...)
	}

	return result
}
