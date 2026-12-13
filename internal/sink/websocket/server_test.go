package websocket

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func newTestSink(t *testing.T) (*Sink, string) {
	t.Helper()

	options := DefaultOptions()
	options.ListenAddress = "127.0.0.1:0"
	options.AcceptTimeout = time.Second

	sink, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := sink.Close(); err != nil {
			t.Errorf("close sink: %v", err)
		}
	})

	url := "ws://" +
		sink.Addr().String() +
		options.Path

	return sink, url
}

func TestSinkAcceptClient(t *testing.T) {
	sink, url := newTestSink(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ws.StatusNormalClosure, "")

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSinkRejectSecondClient(t *testing.T) {
	sink, url := newTestSink(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	first, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close(ws.StatusNormalClosure, "")

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}

	second, response, err := ws.Dial(ctx, url, nil)

	if second != nil {
		_ = second.CloseNow()
	}

	if err == nil {
		t.Fatal("second client was accepted")
	}

	if response == nil ||
		response.StatusCode != http.StatusConflict {
		t.Fatalf(
			"expected HTTP 409, got %v",
			response,
		)
	}
}

func TestSinkAcceptTimeout(t *testing.T) {
	options := DefaultOptions()
	options.ListenAddress = "127.0.0.1:0"
	options.AcceptTimeout = 20 * time.Millisecond

	sink, err := New(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()

	err = sink.WaitForClient(t.Context())

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf(
			"expected deadline exceeded, got %v",
			err,
		)
	}
}

func TestSinkWaitCancellation(t *testing.T) {
	sink, _ := newTestSink(t)

	ctx, cancel := context.WithCancel(t.Context())

	cancel()

	if err := sink.WaitForClient(ctx); !errors.Is(
		err,
		context.Canceled,
	) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestSinkCloseWhileWaiting(t *testing.T) {
	sink, _ := newTestSink(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	result := make(chan error, 1)

	go func() {
		result <- sink.WaitForClient(ctx)
	}()

	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-result:
		if !errors.Is(err, ErrSinkClosed) {
			t.Fatalf(
				"expected ErrSinkClosed, got %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("WaitForClient remained blocked")
	}
}

func TestSinkInvalidOptions(t *testing.T) {
	options := DefaultOptions()
	options.ListenAddress = "127.0.0.1:0"
	options.Path = "events"
	sink, err := New(t.Context(), options)
	if sink != nil {
		defer sink.Close()
	}
	if err == nil || sink != nil {
		t.Fatalf("expected invalid path to prevent startup, got sink %p, error %v", sink, err)
	}
}

func TestSinkAddressInUse(t *testing.T) {
	first, _ := newTestSink(t)
	options := DefaultOptions()
	options.ListenAddress = first.Addr().String()
	second, err := New(t.Context(), options)
	if second != nil {
		defer second.Close()
	}
	var opErr *net.OpError
	if second != nil || !errors.As(err, &opErr) || opErr.Op != "listen" {
		t.Fatalf("expected listen failure on occupied address, got sink %p, error %v", second, err)
	}
}

func requestEndpoint(t *testing.T, method, url string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, method, "http"+strings.TrimPrefix(url, "ws"), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestSinkWrongPath(t *testing.T) {
	_, url := newTestSink(t)
	resp := requestEndpoint(t, http.MethodGet, url+"/missing")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected HTTP 404, got %s", resp.Status)
	}
}

func TestSinkInvalidMethod(t *testing.T) {
	_, url := newTestSink(t)
	resp := requestEndpoint(t, http.MethodPost, url)
	if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != http.MethodGet {
		t.Fatalf("expected HTTP 405 allowing GET, got %s with Allow %q", resp.Status, resp.Header.Get("Allow"))
	}
}

func TestSinkFailedHandshake(t *testing.T) {
	sink, url := newTestSink(t)
	resp := requestEndpoint(t, http.MethodGet, url)
	if resp.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("expected HTTP 426 for missing upgrade, got %s", resp.Status)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ws.StatusNormalClosure, "")
	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSinkConcurrentClients(t *testing.T) {
	_, url := newTestSink(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	const clients = 8
	start := make(chan struct{})
	type result struct {
		conn *ws.Conn
		resp *http.Response
		err  error
	}
	results := make(chan result, clients)
	for range clients {
		go func() {
			<-start
			conn, resp, err := ws.Dial(ctx, url, nil)
			results <- result{conn, resp, err}
		}()
	}
	close(start)
	accepted := 0
	for range clients {
		r := <-results
		if r.err == nil {
			defer r.conn.Close(ws.StatusNormalClosure, "")
			accepted++
		} else if r.resp == nil || r.resp.StatusCode != http.StatusConflict {
			t.Errorf("expected HTTP 409, got response %v, error %v", r.resp, r.err)
		}
	}
	if accepted != 1 {
		t.Fatalf("expected one accepted client, got %d", accepted)
	}
}

func TestSinkCloseIdempotent(t *testing.T) {
	sink, _ := newTestSink(t)
	const callers = 8
	start := make(chan struct{})
	results := make(chan error, callers)
	for range callers {
		go func() {
			<-start
			results <- sink.Close()
		}()
	}
	close(start)
	for range callers {
		if err := <-results; err != nil {
			t.Errorf("concurrent Close: %v", err)
		}
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("repeated Close: %v", err)
	}
}

func TestSinkCloseConnection(t *testing.T) {
	sink, url := newTestSink(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ws.StatusNormalClosure, "")
	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}
	clientClosed := conn.CloseRead(ctx)
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	<-clientClosed.Done()
	if ctx.Err() != nil {
		t.Fatal("client did not observe closure before the deadline")
	}
}

func TestSinkServerFailure(t *testing.T) {
	sink, _ := newTestSink(t)
	result := make(chan error, 1)
	go func() { result <- sink.WaitForClient(t.Context()) }()
	if err := sink.listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected listener failure, got %v", err)
	}
}
