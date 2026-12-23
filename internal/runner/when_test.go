package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/scenario"
)

// MATCH-008-D-01 and MATCH-008-D-06.
func TestRunStreamingWhen(t *testing.T) {
	path := writeEvents(t, "{\"id\":1}\n{\"id\":2}\n")
	for _, tt := range []struct {
		name    string
		matcher string
		wantErr string
	}{
		{"matching payload", `{type: exact, expected: '{"id":1}'}`, ""},
		{"invalid matcher", "{type: exact}", "when: matcher: expected is required"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			definition, err := scenario.Decode(strings.NewReader(fmt.Sprintf(`
version: 1
name: conditional-stream
source: {type: jsonl, path: %q}
transforms:
  - type: duplicate
    probability: 1
    when:
      type: payload
      matcher: %s
sink: {type: stdout}
`, path, tt.matcher)))
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			result, err := Run(t.Context(), definition, &output)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), "validate scenario: transforms: [0] (duplicate): "+tt.wantErr) {
					t.Fatalf("unexpected validation error: %v", err)
				}
				if output.Len() != 0 {
					t.Fatalf("invalid scenario published %q", output.String())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			const want = "{\"id\":1}\n{\"id\":1}\n{\"id\":2}\n"
			if output.String() != want {
				t.Fatalf("got %q, want %q", output.String(), want)
			}
			stats := result.Stats.Transformers
			if len(stats) != 1 || stats[0].InputEvents != 1 || stats[0].AddedEvents != 1 {
				t.Fatalf("unexpected duplicate stats: %+v", stats)
			}
		})
	}
}

// MATCH-008-D-03 through MATCH-008-D-05 and EC-MATCH-010-B.
func TestRunProxyWhenIndependentSessions(t *testing.T) {
	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept upstream: %v", err)
			return
		}
		accepted <- conn
	}))
	defer server.Close()

	t.Setenv("UPSTREAM_WS_URL", "ws"+strings.TrimPrefix(server.URL, "http"))
	t.Setenv("DOWNSTREAM_ADDRESS", "127.0.0.1:0")
	definition, err := scenario.Load("../../examples/scenarios/websocket/proxy-conditional.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := definition.Validate()
	if err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			ctx, timeout := context.WithTimeout(t.Context(), 5*time.Second)
			defer timeout()
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			listening := make(chan string, 1)
			done := make(chan executionResult, 1)
			go func() {
				result, err := ExecuteWithOptions(runCtx, cfg, io.Discard, Options{
					OnProxyListening: func(url string) error {
						listening <- url
						return nil
					},
				})
				done <- executionResult{Result: result, Err: err}
			}()

			var endpoint string
			select {
			case endpoint = <-listening:
			case early := <-done:
				t.Fatalf("proxy exited before listening: %v", early.Err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			client, _, err := ws.Dial(ctx, endpoint, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseNow()
			var upstream *ws.Conn
			select {
			case upstream = <-accepted:
				defer upstream.CloseNow()
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			checkDirection := func(from, to *ws.Conn, input []string, want ...string) {
				t.Helper()
				for _, msg := range input {
					if err := from.Write(ctx, ws.MessageText, []byte(msg)); err != nil {
						t.Fatal(err)
					}
				}
				for _, msg := range want {
					_, payload, err := to.Read(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if string(payload) != msg {
						t.Fatalf("got %q, want %q", payload, msg)
					}
				}
			}
			checkDirection(client, upstream, []string{"request", "response", "end"},
				"request", "request", "response", "end")
			checkDirection(upstream, client, []string{"request", "response", "response", "ack", "end"},
				"request", "ack", "end")

			cancel()
			execution := waitExecution(t, ctx, done)
			if !errors.Is(execution.Err, context.Canceled) {
				t.Fatalf("unexpected proxy error: %v", execution.Err)
			}
			stats := execution.Result.ProxyStats
			if stats == nil || !stats.SessionStarted {
				t.Fatal("missing session stats")
			}
			forward := stats.DownstreamToUpstream.Stats
			reverse := stats.UpstreamToDownstream.Stats
			if forward.InputEvents != 3 || forward.PublishedEvents != 4 || len(forward.Transformers) != 1 ||
				reverse.InputEvents != 5 || reverse.PublishedEvents != 3 || len(reverse.Transformers) != 1 {
				t.Fatalf("unexpected direction stats: %+v", stats)
			}
			dup, drop := forward.Transformers[0], reverse.Transformers[0]
			if !dup.Conditional || dup.MatchedEvents != 1 || dup.SkippedEvents != 2 ||
				dup.InputEvents != 1 || dup.OutputEvents != 2 || dup.AddedEvents != 1 {
				t.Fatalf("unexpected duplicate stats: %+v", forward)
			}
			if !drop.Conditional || drop.MatchedEvents != 2 || drop.SkippedEvents != 3 ||
				drop.InputEvents != 2 || drop.OutputEvents != 0 || drop.RemovedEvents != 2 {
				t.Fatalf("unexpected drop stats: %+v", reverse)
			}
		})
	}
}
