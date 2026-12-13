package runner

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/scenario"
	wssink "github.com/cucccumba/eventchaos/internal/sink/websocket"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
)

type executionResult struct {
	Result Result
	Err    error
}

func executeAsync(
	ctx context.Context,
	definition *scenario.Scenario,
) <-chan executionResult {
	result := make(chan executionResult, 1)

	go func() {
		value, err := Run(
			ctx,
			definition,
			io.Discard,
		)

		result <- executionResult{
			Result: value,
			Err:    err,
		}
	}()

	return result
}

func waitExecution(
	t *testing.T,
	ctx context.Context,
	execution <-chan executionResult,
) executionResult {
	t.Helper()

	select {
	case result := <-execution:
		return result

	case <-ctx.Done():
		t.Fatal("scenario execution did not finish")
		return executionResult{}
	}
}

func webSocketSinkScenario(
	t *testing.T,
	path string,
) (*scenario.Scenario, string) {
	t.Helper()

	address, err := wsutil.FreeAddress()
	if err != nil {
		t.Fatal(err)
	}

	definition := testScenario(path)

	definition.Sink = scenario.ComponentConfig{
		Type: "websocket",
		Params: map[string]any{
			"listen_address": address,
			"path":           "/events",
			"accept_timeout": "3s",
		},
	}

	return definition, "ws://" + address + "/events"
}

func TestExecuteWebSocketSink(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	path := writeEvents(
		t,
		"{\"id\":1}\n{\"id\":2}\n",
	)

	definition, url := webSocketSinkScenario(
		t, path,
	)

	definition.Transforms = []scenario.ComponentConfig{
		{
			Type: "duplicate",
			Params: map[string]any{
				"probability": 1.0,
			},
		},
	}

	execution := executeAsync(ctx, definition)

	conn, err := wsutil.DialWhenReady(
		ctx, url, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	expected := []string{
		`{"id":1}`,
		`{"id":1}`,
		`{"id":2}`,
		`{"id":2}`,
	}

	for _, want := range expected {
		kind, payload, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if kind != ws.MessageText ||
			string(payload) != want {
			t.Fatalf(
				"unexpected event: %v %q",
				kind, payload,
			)
		}
	}

	_, _, err = conn.Read(ctx)

	if ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf(
			"expected normal closure, got %v",
			err,
		)
	}

	result := waitExecution(
		t, ctx, execution,
	)

	if result.Err != nil {
		t.Fatal(result.Err)
	}

	if result.Result.Stats.InputEvents != 2 {
		t.Fatal("expected two input events")
	}

	if result.Result.Stats.PublishedEvents != 4 {
		t.Fatal("expected four published events")
	}

	if len(result.Result.Stats.Transformers) != 1 {
		t.Fatal("expected one transformer")
	}

	if result.Result.Stats.Transformers[0].AddedEvents != 2 {
		t.Fatal("expected two duplicated events")
	}
}

func TestExecuteSinkAcceptTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	definition, _ := webSocketSinkScenario(
		t,
		writeEvents(t, "{}\n"),
	)

	definition.Sink.Params["accept_timeout"] = "50ms"

	_, err := Run(
		ctx,
		definition,
		io.Discard,
	)

	if !errors.Is(err, context.DeadlineExceeded) ||
		ctx.Err() != nil {
		t.Fatalf(
			"expected accept timeout, got %v",
			err,
		)
	}

	address := definition.Sink.Params["listen_address"].(string)

	listener, err := net.Listen(
		"tcp",
		address,
	)
	if err != nil {
		t.Fatalf(
			"sink listener was not released: %v",
			err,
		)
	}

	defer listener.Close()
}

func TestExecuteSourceFailureAfterSinkReady(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	missingFile := filepath.Join(
		t.TempDir(),
		"missing.jsonl",
	)

	definition, url := webSocketSinkScenario(
		t, missingFile,
	)

	execution := executeAsync(
		ctx, definition,
	)

	conn, err := wsutil.DialWhenReady(
		ctx, url, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	_, _, err = conn.Read(ctx)
	if err == nil || ctx.Err() != nil {
		t.Fatalf(
			"expected downstream connection to close, got %v",
			err,
		)
	}

	result := waitExecution(
		t, ctx, execution,
	)

	if !errors.Is(result.Err, os.ErrNotExist) {
		t.Fatalf(
			"expected missing source error, got %v",
			result.Err,
		)
	}

	if result.Result.Stats.PublishedEvents != 0 {
		t.Fatal("unexpected published events")
	}
}

func TestExecuteSourceStartsAfterSinkReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const event = `{"id":1}`
	upstreamConnected := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(upstreamConnected)
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept upstream connection: %v", err)
			return
		}
		defer conn.CloseNow()

		if err := conn.Write(ctx, ws.MessageText, []byte(event)); err != nil {
			t.Errorf("write upstream event: %v", err)
			return
		}
		conn.Close(ws.StatusNormalClosure, "")
	}))
	defer upstream.Close()

	definition, url := webSocketSinkScenario(t, "")
	definition.Source = scenario.ComponentConfig{
		Type: "websocket",
		Params: map[string]any{
			"url": "ws" + strings.TrimPrefix(upstream.URL, "http"),
		},
	}
	execution := executeAsync(ctx, definition)

	probe, err := http.NewRequestWithContext(ctx, http.MethodGet, "http"+strings.TrimPrefix(url, "ws")+"/missing", nil)
	if err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		resp, err := upstream.Client().Do(probe)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("expected sink probe to return 404, got %s", resp.Status)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("sink listener did not become available: %v", err)
		case <-upstreamConnected:
			t.Fatal("source connected before downstream client")
		case <-ticker.C:
		}
	}
	select {
	case <-upstreamConnected:
		t.Fatal("source connected before downstream client")
	default:
	}

	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	select {
	case <-upstreamConnected:
	case <-ctx.Done():
		t.Fatal("source did not connect after downstream client")
	}

	kind, payload, err := conn.Read(ctx)
	if err != nil || kind != ws.MessageText || string(payload) != event {
		t.Fatalf("expected downstream event, got %v %q (error %v)", kind, payload, err)
	}
	if _, _, err := conn.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("expected normal closure, got %v", err)
	}
	if result := waitExecution(t, ctx, execution); result.Err != nil {
		t.Fatal(result.Err)
	}
}

func TestExecuteDownstreamDisconnectWhileUpstreamIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept upstream: %v", err)
			return
		}
		defer conn.CloseNow()
		if err := conn.Write(ctx, ws.MessageText, []byte("{}")); err != nil {
			t.Errorf("write upstream event: %v", err)
			return
		}
		// Keep the source open and idle until the runner closes its connection.
		_, _, _ = conn.Read(ctx)
	}))
	defer upstream.Close()

	definition, url := webSocketSinkScenario(t, "")
	definition.Source = scenario.ComponentConfig{
		Type:   "websocket",
		Params: map[string]any{"url": "ws" + strings.TrimPrefix(upstream.URL, "http")},
	}
	execution := executeAsync(ctx, definition)
	conn, err := wsutil.DialWhenReady(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if _, _, err := conn.Read(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn.CloseNow(); err != nil {
		t.Fatal(err)
	}

	result := waitExecution(t, ctx, execution)
	if !errors.Is(result.Err, wssink.ErrClientDisconnected) {
		t.Fatalf("expected downstream disconnect, got %v", result.Err)
	}
	if result.Result.Stats.PublishedEvents != 1 {
		t.Fatalf("expected one published event, got %+v", result.Result.Stats)
	}
}

func TestExecuteSinkCancellation(t *testing.T) {
	ctx, timeout := context.WithTimeout(t.Context(), 10*time.Second)
	defer timeout()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	definition, _ := webSocketSinkScenario(t, writeEvents(t, "{}\n"))
	address := definition.Sink.Params["listen_address"].(string)
	execution := executeAsync(runCtx, definition)

	// A TCP connection confirms the listener is bound without accepting a WebSocket.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var dialer net.Dialer
	for {
		probe, err := dialer.DialContext(ctx, "tcp", address)
		if err == nil {
			probe.Close()
			break
		}
		select {
		case result := <-execution:
			t.Fatalf("runner exited before cancellation: %v", result.Err)
		case <-ctx.Done():
			t.Fatalf("sink listener did not become available: %v", err)
		case <-ticker.C:
		}
	}

	cancel()
	if result := waitExecution(t, ctx, execution); !errors.Is(result.Err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", result.Err)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("sink listener was not released: %v", err)
	}
	defer listener.Close()
}

func TestExecuteWebSocketSinkFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const event = `{"id":1}`
	definition, url := webSocketSinkScenario(t, writeEvents(t, event+"\n"))
	definition.Transforms = []scenario.ComponentConfig{
		{Type: "reorder", Params: map[string]any{"window": 3}},
	}
	execution := executeAsync(ctx, definition)
	conn, err := wsutil.DialWhenReady(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	kind, payload, err := conn.Read(ctx)
	if err != nil || kind != ws.MessageText || string(payload) != event {
		t.Fatalf("expected buffered event at EOF, got %v %q (error %v)", kind, payload, err)
	}
	if _, _, err := conn.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("expected normal closure after flush, got %v", err)
	}
	if result := waitExecution(t, ctx, execution); result.Err != nil {
		t.Fatal(result.Err)
	}
}

func TestExecuteWebSocketSinkEmptySource(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	definition, url := webSocketSinkScenario(t, writeEvents(t, ""))
	execution := executeAsync(ctx, definition)
	conn, err := wsutil.DialWhenReady(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	if _, payload, err := conn.Read(ctx); ws.CloseStatus(err) != ws.StatusNormalClosure {
		t.Fatalf("expected normal closure before any event, got %q (error %v)", payload, err)
	}
	result := waitExecution(t, ctx, execution)
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	if result.Result.Stats.InputEvents != 0 || result.Result.Stats.PublishedEvents != 0 {
		t.Fatalf("expected zero input and published events, got %+v", result.Result.Stats)
	}
}
