package websocket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/matcher"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func testEndpoint(t *testing.T) (context.Context, string, <-chan *ws.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	accepted := make(chan *ws.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err == nil {
			accepted <- conn
		}
	}))
	t.Cleanup(server.Close)
	return ctx, "ws" + strings.TrimPrefix(server.URL, "http"), accepted
}

func newTestSource(t *testing.T, limit int64) (context.Context, *Source, *ws.Conn) {
	t.Helper()
	ctx, url, accepted := testEndpoint(t)
	source, err := New(ctx, Options{SourceOptions: transport.SourceOptions{URL: url, MaxMessageSize: limit}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	peer := <-accepted
	t.Cleanup(func() { peer.CloseNow() })
	return ctx, source, peer
}

func testConnections(t *testing.T) (context.Context, *ws.Conn, *ws.Conn) {
	t.Helper()
	ctx, url, accepted := testEndpoint(t)
	conn, _, err := ws.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	peer := <-accepted
	t.Cleanup(func() { peer.CloseNow() })
	return ctx, conn, peer
}

func TestSourceNext(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	if err := peer.Write(ctx, ws.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte{0x01, 0x02}); err != nil {
		t.Fatal(err)
	}

	expected := []struct {
		payload     []byte
		messageType string
	}{
		{[]byte("hello"), "text"},
		{[]byte{0x01, 0x02}, "binary"},
	}

	for _, want := range expected {
		got, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(got.Payload, want.payload) {
			t.Errorf(
				"payload = %v, want %v",
				got.Payload,
				want.payload,
			)
		}

		gotType := string(
			got.Headers[transport.MessageTypeHeader],
		)

		if gotType != want.messageType {
			t.Errorf(
				"message type = %s, want %s",
				gotType,
				want.messageType,
			)
		}
	}

	go peer.Close(ws.StatusNormalClosure, "")
	_, err := source.Next(ctx)

	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestSourcePongAndOverflowWhileConsumerPaused(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	peerClosed := peer.CloseRead(ctx)
	for i := 0; i < transport.DefaultReadBufferEvents; i++ {
		if err := peer.Write(ctx, ws.MessageBinary, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	// The peer must receive a pong even with a full queue and no Next call.
	if err := peer.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if err := peer.Write(ctx, ws.MessageBinary, []byte("overflow")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-peerClosed.Done():
	case <-ctx.Done():
		t.Fatal("source kept the overflowing connection open")
	}
	for i := 0; i < transport.DefaultReadBufferEvents; i++ {
		ev, err := source.Next(ctx)
		if err != nil || !bytes.Equal(ev.Payload, []byte{byte(i)}) {
			t.Fatalf("queued event %d: got %x, error %v", i, ev.Payload, err)
		}
	}
	if _, err := source.Next(ctx); !errors.Is(err, ErrReadQueueFull) {
		t.Fatalf("expected queue overflow, got %v", err)
	}
}

func TestReadBufferPayloadBudget(t *testing.T) {
	ctx, url, accepted := testEndpoint(t)
	source, err := New(ctx, Options{
		SourceOptions: transport.SourceOptions{
			URL: url, MaxMessageSize: 1024,
			ReadBuffer: transport.ReadBufferLimits{MaxEvents: 10, MaxBytes: 4},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	peer := <-accepted
	defer peer.CloseNow()
	closed := peer.CloseRead(ctx)

	send := func(payload string) {
		t.Helper()
		if err := peer.Write(ctx, ws.MessageText, []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(payload string) {
		t.Helper()
		ev, err := source.Next(ctx)
		if err != nil || string(ev.Payload) != payload {
			t.Fatalf("expected %q, got %q, error %v", payload, ev.Payload, err)
		}
	}
	send("abcd")
	expect("abcd")
	send("abc")
	send("d")
	send("e")
	select {
	case <-closed.Done():
	case <-ctx.Done():
		t.Fatal("source did not close after exceeding the byte limit")
	}
	expect("abc")
	expect("d")
	if _, err := source.Next(ctx); !errors.Is(err, ErrReadQueueFull) {
		t.Fatalf("expected payload budget overflow, got %v", err)
	}
}

func TestSourceReadLimit(t *testing.T) {
	ctx, source, peer := newTestSource(t, 4)
	if err := peer.Write(ctx, ws.MessageText, []byte("12345")); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Next(ctx); !errors.Is(err, ws.ErrMessageTooBig) {
		t.Fatalf("Next() error = %v, want ErrMessageTooBig", err)
	}
}

func TestSourceCancellation(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := source.Next(readCtx)
		result <- err
	}()

	// Keep the connection active while withholding application data.
	peer.CloseRead(ctx)
	if err := peer.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Next() error = %v, want context.Canceled", err)
		}
	case <-ctx.Done():
		t.Fatal("Next() stayed blocked after cancellation")
	}
}

func TestSourceUnexpectedClose(t *testing.T) {
	ctx, source, peer := newTestSource(t, 1024)
	go peer.Close(ws.StatusInternalError, "server failure")
	_, err := source.Next(ctx)
	if errors.Is(err, io.EOF) || ws.CloseStatus(err) != ws.StatusInternalError {
		t.Fatalf("Next() error = %v, want internal-error close", err)
	}
}

func TestToEventRejectsInvalidType(t *testing.T) {
	if _, err := transport.ToEvent(ws.MessageType(0), nil); err == nil {
		t.Fatal("ToEvent() accepted an unsupported message type")
	}
}

func TestSourceAuthentication(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			if r.Header.Get("Authorization") != "Bearer test-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}

			if r.Header.Get("X-Tenant-ID") != "tenant-123" {
				w.WriteHeader(http.StatusForbidden)
				return
			}

			conn, err := ws.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer conn.CloseNow()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			_ = conn.Write(
				ctx,
				ws.MessageText,
				[]byte("authenticated"),
			)
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		SourceOptions: transport.SourceOptions{
			URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
			MaxMessageSize: 1024,
		},
		Headers: http.Header{
			"Authorization": {"Bearer test-token"},
			"X-Tenant-ID":   {"tenant-123"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer source.conn.CloseNow()

	got, err := source.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if string(got.Payload) != "authenticated" {
		t.Fatalf("unexpected payload: %s", got.Payload)
	}
}

func TestSourceAuthenticationFailure(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			w.WriteHeader(http.StatusUnauthorized)
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		SourceOptions: transport.SourceOptions{
			URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
			MaxMessageSize: 1024,
		},
		Headers: http.Header{
			"Authorization": {"Bearer invalid-token"},
		},
	})

	if source != nil {
		source.conn.CloseNow()
		t.Fatal("expected nil source")
	}

	if !errors.Is(err, ws.ErrBadStatus) {
		t.Fatalf("expected ErrBadStatus, got %v", err)
	}
}

func TestSourceInitializationPreservesPendingEvents(t *testing.T) {
	server := httptest.NewServer(
		http.HandlerFunc(func(
			w http.ResponseWriter,
			r *http.Request,
		) {
			conn, err := ws.Accept(w, r, nil)
			if err != nil {
				t.Errorf("accept websocket: %v", err)
				return
			}
			defer conn.CloseNow()

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			messageType, payload, err := conn.Read(ctx)
			if err != nil {
				t.Errorf("read subscription: %v", err)
				return
			}

			if messageType != ws.MessageText ||
				string(payload) != "subscribe" {
				t.Error("unexpected subscription message")
				return
			}

			for _, message := range []string{
				"event-1",
				"event-2",
				"ack",
				"event-3",
			} {
				if err := conn.Write(
					ctx,
					ws.MessageText,
					[]byte(message),
				); err != nil {
					t.Errorf("write message: %v", err)
					return
				}
			}

			_ = conn.Close(ws.StatusNormalClosure, "")
		}),
	)
	defer server.Close()

	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	source, err := New(ctx, Options{
		SourceOptions: transport.SourceOptions{
			URL:            "ws" + strings.TrimPrefix(server.URL, "http"),
			MaxMessageSize: 1024,
		},
		Initialization: transport.InitializationOptions{
			MaxPendingEvents: 10,
			MaxPendingBytes:  1024,

			Steps: []transport.InitializationStep{
				{
					Message: transport.InitialMessage{
						Type:    ws.MessageText,
						Payload: []byte("subscribe"),
					},
					SuccessMatcher:  transport.PayloadMatcherAdapter{Matcher: matcher.ExactMatcher{Expected: []byte("ack")}},
					ResponseTimeout: time.Second,
				},
			},
		},
	})

	if err != nil {
		t.Fatal(err)
	}
	defer source.conn.CloseNow()

	for _, want := range []string{
		"event-1",
		"event-2",
		"event-3",
	} {
		got, err := source.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}

		if string(got.Payload) != want {
			t.Fatalf(
				"payload = %s, want %s",
				got.Payload,
				want,
			)
		}
	}

	if _, err := source.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestInitialMessageValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kind    ws.MessageType
		payload string
		valid   bool
	}{
		{"UTF-8 text", ws.MessageText, "hÃ©llo", true},
		{"invalid UTF-8 text", ws.MessageText, "\xff", false},
		{"arbitrary binary", ws.MessageBinary, "\xff", true},
		{"unsupported type", 0, "hello", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := transport.InitialMessage{Type: tc.kind, Payload: []byte(tc.payload)}
			if err := msg.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v, want valid = %t", err, tc.valid)
			}
		})
	}
}

func checkMatch(t *testing.T, matcher transport.ResponseMatcher, kind ws.MessageType, payload string, want bool) {
	t.Helper()
	got, err := matcher.Match(kind, []byte(payload))
	if err != nil || got != want {
		t.Fatalf("Match(%q) = %t, %v; want %t, nil", payload, got, err, want)
	}
}

func TestExactMatcher(t *testing.T) {
	m := transport.PayloadMatcherAdapter{Matcher: matcher.ExactMatcher{Expected: []byte("ack")}}
	checkMatch(t, m, ws.MessageText, "ack", true)
	checkMatch(t, m, ws.MessageBinary, "ack", true)
	checkMatch(t, m, ws.MessageText, "acknowledged", false)
}

func TestContainsMatcher(t *testing.T) {
	m := transport.PayloadMatcherAdapter{Matcher: matcher.ContainsMatcher{Expected: []byte("ack")}}
	checkMatch(t, m, ws.MessageBinary, "server acknowledged", true)
	checkMatch(t, m, ws.MessageText, "server ready", false)
}

func TestRegexMatcher(t *testing.T) {
	m := transport.PayloadMatcherAdapter{Matcher: matcher.RegexMatcher{Pattern: regexp.MustCompile("^ack-[0-9]+$")}, TextOnly: true}
	checkMatch(t, m, ws.MessageText, "ack-123", true)
	checkMatch(t, m, ws.MessageText, "ack-x", false)
	checkMatch(t, m, ws.MessageBinary, "ack-123", false)
}

func jsonResponseMatcher(t *testing.T, conditions ...matcher.JSONCondition) transport.ResponseMatcher {
	t.Helper()
	m, err := matcher.NewJSONMatcher(conditions)
	if err != nil {
		t.Fatal(err)
	}
	return transport.PayloadMatcherAdapter{
		Matcher:  m,
		TextOnly: true,
	}
}

func TestJSONMatcher(t *testing.T) {
	m := jsonResponseMatcher(t,
		matcher.JSONCondition{Path: "sub.id", Expected: []byte("42")},
		matcher.JSONCondition{Path: "ready", Expected: []byte("true")},
	)
	const ack = `{"sub":{"id":42},"ready":true}`
	checkMatch(t, m, ws.MessageText, ack, true)
	checkMatch(t, m, ws.MessageBinary, ack, false)
	checkMatch(t, m, ws.MessageText, `{"sub":{"id":"42"},"ready":true}`, false)
	checkMatch(t, m, ws.MessageText, `{"sub":{"id":42},"ready":false}`, false)
	checkMatch(t, m, ws.MessageText, `{"sub":{},"ready":true}`, false)
	checkMatch(t, m, ws.MessageText, "invalid JSON", false)
}

func TestInitializationJSONResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reply   string
		wantErr error
	}{
		{"success", `{"type":"reply","status":"ok"}`, nil},
		{"rejection", `{"status":"denied"}`, transport.ErrInitializationRejected},
		{"rejection takes precedence", `{"type":"reply","status":"denied"}`, transport.ErrInitializationRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, conn, peer := testConnections(t)
			opts := initializationOptions()
			opts.Steps[0].SuccessMatcher = jsonResponseMatcher(t, matcher.JSONCondition{Path: "type", Expected: []byte(`"reply"`)})
			opts.Steps[0].RejectMatcher = jsonResponseMatcher(t, matcher.JSONCondition{Path: "status", Expected: []byte(`"denied"`)})
			if err := peer.Write(ctx, ws.MessageText, []byte(tc.reply)); err != nil {
				t.Fatal(err)
			}
			_, err := transport.Initialize(ctx, conn, opts)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Initialize() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func initializationOptions() transport.InitializationOptions {
	return transport.InitializationOptions{
		Steps: []transport.InitializationStep{{
			Message:         transport.InitialMessage{Type: ws.MessageText, Payload: []byte("subscribe")},
			SuccessMatcher:  transport.PayloadMatcherAdapter{Matcher: matcher.ExactMatcher{Expected: []byte("ack")}},
			ResponseTimeout: time.Second,
		}},
		MaxPendingEvents: 2, MaxPendingBytes: 32,
	}
}

func TestInitializationValidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		invalidate func(*transport.InitializationOptions)
	}{
		{"message type", func(o *transport.InitializationOptions) { o.Steps[0].Message.Type = 0 }},
		{"timeout", func(o *transport.InitializationOptions) { o.Steps[0].ResponseTimeout = 0 }},
		{"event limit", func(o *transport.InitializationOptions) { o.MaxPendingEvents = 0 }},
		{"byte limit", func(o *transport.InitializationOptions) { o.MaxPendingBytes = -1 }},
		{"empty substring", func(o *transport.InitializationOptions) {
			o.Steps[0].SuccessMatcher = transport.PayloadMatcherAdapter{Matcher: matcher.ContainsMatcher{}}
		}},
		{"nil regex", func(o *transport.InitializationOptions) {
			o.Steps[0].SuccessMatcher = transport.PayloadMatcherAdapter{Matcher: matcher.RegexMatcher{}, TextOnly: true}
		}},
		{"missing JSON conditions", func(o *transport.InitializationOptions) {
			o.Steps[0].SuccessMatcher = transport.PayloadMatcherAdapter{Matcher: matcher.JSONMatcher{}}
		}},
		{"invalid reject matcher", func(o *transport.InitializationOptions) {
			o.Steps[0].RejectMatcher = transport.PayloadMatcherAdapter{Matcher: matcher.JSONMatcher{}}
		}},
		{"reject without success", func(o *transport.InitializationOptions) {
			o.Steps[0].RejectMatcher = o.Steps[0].SuccessMatcher
			o.Steps[0].SuccessMatcher = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := initializationOptions()
			tc.invalidate(&opts)
			if err := opts.Validate(); err == nil {
				t.Fatal("Validate accepted invalid options")
			}
		})
	}
}

func TestInitializationMultipleSteps(t *testing.T) {
	ctx, conn, peer := testConnections(t)
	opts := initializationOptions()
	second := transport.InitialMessage{Type: ws.MessageBinary, Payload: []byte("start")}
	opts.Steps = append(opts.Steps, transport.InitializationStep{Message: second})
	done := make(chan error, 1)
	go func() {
		_, err := transport.Initialize(ctx, conn, opts)
		done <- err
	}()
	kind, payload, err := peer.Read(ctx)
	if err != nil || kind != ws.MessageText || string(payload) != "subscribe" {
		t.Fatalf("first request = %v %q, %v", kind, payload, err)
	}
	read := make(chan error, 1)
	go func() {
		kind, payload, err := peer.Read(ctx)
		if err == nil && (kind != second.Type || !bytes.Equal(payload, second.Payload)) {
			err = fmt.Errorf("unexpected second request: %v %q", kind, payload)
		}
		read <- err
	}()
	select {
	case err := <-read:
		t.Fatalf("second read completed before ACK: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := peer.Write(ctx, ws.MessageText, []byte("ack")); err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestInitializationWithoutMatcher(t *testing.T) {
	ctx, conn, peer := testConnections(t)
	msg := transport.InitialMessage{Type: ws.MessageBinary, Payload: []byte{0xff}}
	opts := transport.InitializationOptions{Steps: []transport.InitializationStep{{Message: msg}}}
	pending, err := transport.Initialize(ctx, conn, opts)
	if err != nil || len(pending) != 0 {
		t.Fatalf("Initialize() = %v, %v", pending, err)
	}
	kind, payload, err := peer.Read(ctx)
	if err != nil || kind != msg.Type || !bytes.Equal(payload, msg.Payload) {
		t.Fatalf("request = %v %x, %v", kind, payload, err)
	}
}

func TestInitializationTimeout(t *testing.T) {
	ctx, conn, _ := testConnections(t)
	opts := initializationOptions()
	opts.Steps[0].ResponseTimeout = 20 * time.Millisecond
	_, err := transport.Initialize(ctx, conn, opts)
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("Initialize() error = %v, parent context error = %v", err, ctx.Err())
	}
}

func TestInitializationCancellation(t *testing.T) {
	ctx, conn, peer := testConnections(t)
	initCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := transport.Initialize(initCtx, conn, initializationOptions())
		done <- err
	}()
	if _, _, err := peer.Read(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Initialize() error = %v, want context.Canceled", err)
	}
}

func checkPendingLimit(t *testing.T, opts transport.InitializationOptions, wantError string) {
	t.Helper()
	ctx, conn, peer := testConnections(t)
	for _, payload := range []string{"ab", "cd", "ack"} {
		if err := peer.Write(ctx, ws.MessageText, []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	pending, err := transport.Initialize(ctx, conn, opts)
	if wantError == "" {
		if err != nil || len(pending) != 2 {
			t.Fatalf("at limit: got %d pending events, error %v", len(pending), err)
		}
	} else if err == nil || !strings.Contains(err.Error(), wantError) {
		t.Fatalf("Initialize() error = %v, want %q", err, wantError)
	}
}

func TestInitializationPendingEventsLimit(t *testing.T) {
	opts := initializationOptions()
	checkPendingLimit(t, opts, "")
	opts.MaxPendingEvents = 1
	checkPendingLimit(t, opts, "pending event count limit exceeded")
}

func TestInitializationPendingBytesLimit(t *testing.T) {
	opts := initializationOptions()
	opts.MaxPendingBytes = 4
	checkPendingLimit(t, opts, "")
	opts.MaxPendingBytes--
	checkPendingLimit(t, opts, "pending payload size limit exceeded")
}

func TestSourceInitializationFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	closed := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := ws.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept: %v", err)
			return
		}
		defer conn.CloseNow()
		if _, _, err := conn.Read(ctx); err != nil {
			t.Errorf("read request: %v", err)
			return
		}
		if err := conn.Write(ctx, ws.MessageText, []byte("event")); err != nil {
			t.Errorf("write event: %v", err)
			return
		}
		_, _, err = conn.Read(ctx)
		closed <- err
	}))
	defer server.Close()
	opts := initializationOptions()
	opts.MaxPendingBytes = 1
	source, err := New(ctx, Options{SourceOptions: transport.SourceOptions{URL: "ws" + strings.TrimPrefix(server.URL, "http"), MaxMessageSize: 1024},
		Initialization: opts})
	if source != nil {
		defer source.conn.CloseNow()
		t.Fatal("New returned a source after initialization failed")
	}
	if err == nil || !strings.Contains(err.Error(), "pending payload size limit exceeded") {
		t.Fatalf("unexpected initialization error: %v", err)
	}
	select {
	case err := <-closed:
		if err == nil || ctx.Err() != nil {
			t.Fatalf("expected peer to observe connection closure, got %v (context %v)", err, ctx.Err())
		}
	case <-ctx.Done():
		t.Fatal("connection remained open after initialization failed")
	}
}
