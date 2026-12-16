package scenario

import (
	"strings"
	"testing"
)

func TestValidateProxyTLS(t *testing.T) {
	const data = `
version: 1
name: secure-proxy

proxy:
  type: websocket

  upstream:
    url: wss://localhost:9090/events

    tls:
      ca_file: upstream-ca.crt
      cert_file: upstream-client.crt
      key_file: upstream-client.key
      server_name: nms.example.com

    forward_headers:
      - Authorization

  downstream:
    tls:
      cert_file: proxy.crt
      key_file: proxy.key
      client_ca_file: downstream-ca.crt
      require_client_cert: true
`

	definition, err := Decode(
		strings.NewReader(data),
	)
	if err != nil {
		t.Fatal(err)
	}

	validated, err := definition.Validate()
	if err != nil {
		t.Fatal(err)
	}

	cfg, ok := validated.Proxy.(WebSocketProxyConfig)
	if !ok {
		t.Fatal("unexpected proxy configuration")
	}

	upstream := cfg.Upstream.TLS

	if upstream == nil {
		t.Fatal("upstream TLS configuration is missing")
	}

	if upstream.CAFile != "upstream-ca.crt" ||
		upstream.CertFile != "upstream-client.crt" ||
		upstream.KeyFile != "upstream-client.key" ||
		upstream.ServerName != "nms.example.com" {
		t.Fatal("unexpected upstream TLS configuration")
	}

	if upstream.InsecureSkipVerify {
		t.Fatal("certificate verification disabled")
	}

	downstream := cfg.Downstream.TLS

	if downstream == nil {
		t.Fatal("downstream TLS configuration is missing")
	}

	if downstream.CertFile != "proxy.crt" ||
		downstream.KeyFile != "proxy.key" ||
		downstream.ClientCAFile != "downstream-ca.crt" {
		t.Fatal("unexpected downstream TLS configuration")
	}

	if !downstream.RequireClientCert {
		t.Fatal("mutual TLS is disabled")
	}
}

func TestRejectInvalidProxyTLS(t *testing.T) {
	tests := []struct {
		name    string
		config  string
		wantErr string
	}{
		{
			name: "TLS with plain websocket",
			config: `
  upstream:
    url: ws://localhost/events
    tls:
      insecure_skip_verify: true
`,
			wantErr: "requires wss scheme",
		},
		{
			name: "missing upstream private key",
			config: `
  upstream:
    url: wss://localhost/events
    tls:
      cert_file: client.crt
`,
			wantErr: "must be specified together",
		},
		{
			name: "missing downstream certificate",
			config: `
  upstream:
    url: ws://localhost/events

  downstream:
    tls:
      key_file: proxy.key
`,
			wantErr: "cert_file and key_file are required",
		},
		{
			name: "missing client CA",
			config: `
  upstream:
    url: ws://localhost/events

  downstream:
    tls:
      cert_file: proxy.crt
      key_file: proxy.key
      require_client_cert: true
`,
			wantErr: "client_ca_file is required",
		},
		{
			name: "unknown TLS parameter",
			config: `
  upstream:
    url: wss://localhost/events
    tls:
      unknown: true
`,
			wantErr: "unknown parameters",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := `
version: 1
name: invalid-tls

proxy:
  type: websocket
` + tt.config

			definition, err := Decode(
				strings.NewReader(data),
			)
			if err != nil {
				t.Fatal(err)
			}

			_, err = definition.Validate()

			if err == nil {
				t.Fatal("expected TLS validation error")
			}

			if !strings.Contains(
				err.Error(),
				tt.wantErr,
			) {
				t.Fatalf(
					"unexpected error: %v",
					err,
				)
			}
		})
	}
}
