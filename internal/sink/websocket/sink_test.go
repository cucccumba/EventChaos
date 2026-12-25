package websocket

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func newConnectedTestSink(
	t *testing.T,
) (context.Context, *Sink, *ws.Conn) {
	t.Helper()

	sink, url := newTestSink(t)

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)

	t.Cleanup(cancel)

	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		_ = conn.Close(ws.StatusNormalClosure, "")
	})

	if err := sink.WaitForClient(ctx); err != nil {
		t.Fatal(err)
	}

	return ctx, sink, conn
}

func TestSinkPublishText(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)

	payload := []byte(`{"id":1}`)

	if err := sink.Publish(ctx, event.Event{
		Payload: payload,
	}); err != nil {
		t.Fatal(err)
	}

	kind, got, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if kind != ws.MessageText {
		t.Fatalf("unexpected message type: %v", kind)
	}

	if !bytes.Equal(got, payload) {
		t.Fatalf("unexpected payload: %q", got)
	}
}

func TestSinkPublishBinary(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)

	payload := []byte{0x01, 0xff, 0x02}

	ev, err := transport.ToEvent(
		ws.MessageBinary,
		payload,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := sink.Publish(ctx, ev); err != nil {
		t.Fatal(err)
	}

	kind, got, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if kind != ws.MessageBinary {
		t.Fatalf("unexpected message type: %v", kind)
	}

	if !bytes.Equal(got, payload) {
		t.Fatalf("unexpected payload: %x", got)
	}
}

func TestSinkPublishWithoutClient(t *testing.T) {
	sink, _ := newTestSink(t)

	err := sink.Publish(t.Context(), event.Event{
		Payload: []byte("hello"),
	})

	if !errors.Is(err, ErrClientNotConnected) {
		t.Fatalf(
			"expected ErrClientNotConnected, got %v",
			err,
		)
	}
}

func TestSinkPingPong(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)

	conn.CloseRead(ctx)

	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("ping failed: %v", err)
	}

	// Finish the close handshake before t.Context cancels the client's reader.
	if err := sink.Close(); err != nil {
		t.Fatalf("close after ping: %v", err)
	}
}

func TestSinkGracefulClose(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)

	result := make(chan error, 1)

	go func() {
		_, _, err := conn.Read(ctx)
		result <- err
	}()

	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-result:
		if ws.CloseStatus(err) != ws.StatusNormalClosure {
			t.Fatalf(
				"expected normal closure, got %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("client did not receive close frame")
	}
}

func TestSinkPublishAfterClose(t *testing.T) {
	sink, _ := newTestSink(t)

	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}

	err := sink.Publish(t.Context(), event.Event{
		Payload: []byte("hello"),
	})

	if !errors.Is(err, ErrSinkClosed) {
		t.Fatalf("expected ErrSinkClosed, got %v", err)
	}
}

func publishText(t *testing.T, ctx context.Context, sink *Sink, payload string) {
	t.Helper()
	if err := sink.Publish(ctx, event.Event{Payload: []byte(payload)}); err != nil {
		t.Fatal(err)
	}
}

func expectText(t *testing.T, ctx context.Context, conn *ws.Conn, want string) {
	t.Helper()
	kind, payload, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if kind != ws.MessageText || string(payload) != want {
		t.Fatalf("received (%v, %q), want text %q", kind, payload, want)
	}
}

func TestSinkPublishMultipleEvents(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	messages := []string{"first", "second", "third"}
	for _, msg := range messages {
		publishText(t, ctx, sink, msg)
	}
	for _, msg := range messages {
		expectText(t, ctx, conn, msg)
	}
}

func TestSinkPublishInvalidUTF8(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	if err := sink.Publish(ctx, event.Event{Payload: []byte{0xff}}); err == nil {
		t.Fatal("expected invalid UTF-8 to fail")
	}
	publishText(t, ctx, sink, "valid")
	expectText(t, ctx, conn, "valid")
}

func TestSinkPublishCancellation(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err := sink.Publish(canceled, event.Event{Payload: []byte("canceled")})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	publishText(t, ctx, sink, "next")
	expectText(t, ctx, conn, "next")
}

func TestSinkPublishWriteTimeout(t *testing.T) {
	ctx, sink, _ := newConnectedTestSink(t)
	sink.options.WriteTimeout = 20 * time.Millisecond
	// Holding the connection's writer blocks Publish without filling TCP buffers.
	writer, err := sink.conn.Writer(ctx, ws.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	err = sink.Publish(ctx, event.Event{Payload: []byte("blocked")})
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("expected sink write timeout, got %v (parent context: %v)", err, ctx.Err())
	}
}

func TestSinkPublishPreservesParentTimeoutCause(t *testing.T) {
	ctx, sink, _ := newConnectedTestSink(t)
	sink.options.WriteTimeout = time.Minute
	writer, err := sink.conn.Writer(ctx, ws.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	cause := errors.New("parent deadline")
	ctx, cancel := context.WithTimeoutCause(ctx, 20*time.Millisecond, cause)
	defer cancel()
	if err := sink.Publish(ctx, event.Event{Payload: []byte("blocked")}); !errors.Is(err, cause) {
		t.Fatalf("Publish error = %v, want %v", err, cause)
	}
}

func disconnectClient(t *testing.T, ctx context.Context, sink *Sink, conn *ws.Conn) {
	t.Helper()
	if err := conn.CloseNow(); err != nil {
		t.Fatal(err)
	}
	for {
		err := sink.WaitForClient(ctx)
		if errors.Is(err, ErrClientDisconnected) {
			return
		}
		if err != nil {
			t.Fatalf("waiting for disconnect: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("sink did not detect disconnect")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestSinkClientDisconnect(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	disconnectClient(t, ctx, sink, conn)
	if err := sink.Publish(ctx, event.Event{}); !errors.Is(err, ErrClientDisconnected) {
		t.Fatalf("expected client disconnect, got %v", err)
	}
}

func TestSinkRejectClientAfterDisconnect(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	disconnectClient(t, ctx, sink, conn)
	url := "ws://" + sink.Addr().String() + sink.options.Path
	second, resp, err := ws.Dial(ctx, url, nil)
	if second != nil {
		defer second.CloseNow()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusConflict {
		t.Fatalf("expected HTTP 409, got response %v, error %v", resp, err)
	}
}

func TestSinkIgnoresIncomingMessages(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	if err := conn.Write(ctx, ws.MessageText, []byte("incoming")); err != nil {
		t.Fatal(err)
	}
	publishText(t, ctx, sink, "outgoing")
	expectText(t, ctx, conn, "outgoing")
}

func TestSinkIncomingMessageLimit(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	if err := conn.Write(ctx, ws.MessageBinary, make([]byte, sink.options.MaxIncomingMessageSize+1)); err != nil {
		t.Fatal(err)
	}
	_, _, err := conn.Read(ctx)
	if ws.CloseStatus(err) != ws.StatusMessageTooBig {
		t.Fatalf("expected oversized message close, got %v", err)
	}

	// The peer can receive the close frame before the sink records the disconnect.
	select {
	case err := <-sink.ClientErrors():
		if !errors.Is(err, ErrClientDisconnected) {
			t.Fatalf("expected client disconnect, got %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for sink to detect disconnect: %v", ctx.Err())
	}
}

func TestSinkConcurrentPublishAndClose(t *testing.T) {
	ctx, sink, conn := newConnectedTestSink(t)
	go func() {
		for {
			if _, _, err := conn.Read(ctx); err != nil {
				return
			}
		}
	}()
	published := make(chan error, 1)
	first := make(chan error, 1)
	go func() {
		ev := event.Event{Payload: []byte("event")}
		err := sink.Publish(ctx, ev)
		first <- err
		for err == nil {
			err = sink.Publish(ctx, ev)
		}
		published <- err
	}()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-published:
		if errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			t.Fatalf("publisher timed out: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("publisher remained blocked after Close")
	}
	if err := sink.Publish(ctx, event.Event{}); !errors.Is(err, ErrSinkClosed) {
		t.Fatalf("expected closed sink, got %v", err)
	}
}

type pausedHandshake struct {
	*httptest.ResponseRecorder
	started chan struct{}
	resume  chan struct{}
}

func (w *pausedHandshake) WriteHeader(status int) {
	close(w.started)
	<-w.resume
	w.ResponseRecorder.WriteHeader(status)
}

func TestSinkCloseDuringHandshake(t *testing.T) {
	sink, _ := newTestSink(t)
	w := &pausedHandshake{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	req := httptest.NewRequest(http.MethodGet, sink.options.Path, nil)
	go sink.handleRequest(w, req)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resume := sync.OnceFunc(func() { close(w.resume) })
	defer resume()
	select {
	case <-w.started:
	case <-ctx.Done():
		t.Fatal("handshake did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- sink.Close() }()
	select {
	case <-sink.serverDone:
	case <-ctx.Done():
		t.Fatal("server did not stop")
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned during handshake: %v", err)
	default:
	}
	resume()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close remained blocked after handshake")
	}
}
