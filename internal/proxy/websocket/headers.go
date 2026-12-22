package websocket

import (
	"net/http"
	"strings"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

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
		if transport.IsReservedHeader(name) {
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
