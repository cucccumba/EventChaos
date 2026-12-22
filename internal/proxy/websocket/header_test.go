package websocket

import (
	"net/http"
	"testing"
)

func TestCloneHeaders(t *testing.T) {
	original := http.Header{
		"Authorization": {"Bearer original"},
		"X-Custom":      {"first", "second"},
	}

	cloned := cloneHeaders(original)

	if cloned.Get("Authorization") !=
		"Bearer original" {
		t.Fatal("header was not canonicalized")
	}

	original["Authorization"][0] =
		"Bearer modified"

	original["X-Custom"][0] = "modified"

	if cloned.Get("Authorization") !=
		"Bearer original" {
		t.Fatal("authorization values are shared")
	}

	if cloned.Get("X-Custom") != "first" {
		t.Fatal("custom header values are shared")
	}
}

func TestExtractForwardedHeaders(t *testing.T) {
	headers := http.Header{
		"Authorization": {"Bearer test-token"},
		"Cookie":        {"session=secret"},
		"X-Request-Id":  {"request-123"},
		"X-Custom":      {"first", "second"},

		"Connection": {
			"Upgrade, X-Hop-By-Hop",
		},

		"X-Hop-By-Hop": {"internal-value"},
	}

	allowed := cloneForwardHeaders([]string{
		"authorization",
		"x-request-id",
		"x-custom",
		"x-hop-by-hop",
	})

	result := extractForwardedHeaders(
		headers,
		allowed,
	)

	if result.Get("Authorization") !=
		"Bearer test-token" {
		t.Fatal("authorization was not forwarded")
	}

	if result.Get("X-Request-ID") != "request-123" {
		t.Fatal("request ID was not forwarded")
	}

	values := result.Values("X-Custom")

	if len(values) != 2 ||
		values[0] != "first" ||
		values[1] != "second" {
		t.Fatal("multiple values were not preserved")
	}

	if result.Get("Cookie") != "" {
		t.Fatal("non-allowlisted cookie was forwarded")
	}

	if result.Get("X-Hop-By-Hop") != "" {
		t.Fatal("hop-by-hop header was forwarded")
	}

	headers["Authorization"][0] = "modified"

	if result.Get("Authorization") !=
		"Bearer test-token" {
		t.Fatal("forwarded header values are shared")
	}
}

func TestMergeUpstreamHeaders(t *testing.T) {
	static := http.Header{
		"Authorization": {"Bearer configured"},
		"X-Static":      {"static-value"},
	}

	forwarded := http.Header{
		"Authorization": {"Bearer downstream"},
		"X-Request-Id":  {"request-123"},
	}

	result := mergeUpstreamHeaders(
		static,
		forwarded,
	)

	values := result.Values("Authorization")

	if len(values) != 1 ||
		values[0] != "Bearer configured" {
		t.Fatal("static authorization must take precedence")
	}

	if result.Get("X-Static") != "static-value" {
		t.Fatal("static header was lost")
	}

	if result.Get("X-Request-ID") != "request-123" {
		t.Fatal("forwarded header was lost")
	}

	result.Set("Authorization", "modified")

	if static.Get("Authorization") !=
		"Bearer configured" {
		t.Fatal("static configuration was modified")
	}

	if forwarded.Get("Authorization") !=
		"Bearer downstream" {
		t.Fatal("forwarded configuration was modified")
	}
}
