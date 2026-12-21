package websocket

import (
	"reflect"
	"testing"
	"time"
)

func TestServerDefaults(t *testing.T) {
	sink, err := ValidateSink(nil)
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := ValidateProxy(map[string]any{
		"upstream": map[string]any{"url": "ws://localhost/events"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := sink.ServerOptions
	want.AcceptTimeout = time.Minute
	if got := proxy.RuntimeOptions().Downstream.ServerOptions; !reflect.DeepEqual(got, want) {
		t.Fatalf("downstream defaults = %+v, want %+v", got, want)
	}
}

func TestSharedServerParameters(t *testing.T) {
	params := map[string]any{
		"listen_address":      "[::1]:0",
		"path":                "/stream",
		"accept_timeout":      "3s",
		"write_timeout":       "4s",
		"read_header_timeout": "2s",
		"origin_patterns":     []any{"*.example.org"},
	}
	sink, err := ValidateSink(params)
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := ValidateProxy(map[string]any{
		"upstream":   map[string]any{"url": "ws://localhost/events"},
		"downstream": params,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := proxy.RuntimeOptions().Downstream.ServerOptions
	if !reflect.DeepEqual(got, sink.ServerOptions) {
		t.Fatalf("downstream = %+v, want %+v", got, sink.ServerOptions)
	}
	if len(got.OriginPatterns) != 1 {
		t.Fatalf("unexpected origins: %v", got.OriginPatterns)
	}
	got.OriginPatterns[0] = "changed"
	if proxy.Downstream.OriginPatterns[0] != "*.example.org" {
		t.Fatal("runtime origin patterns share storage with the scenario")
	}
}
