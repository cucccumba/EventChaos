package websocket

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestIsRetryable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"unknown", errors.New("failure"), false},
		{"canceled", context.Canceled, false},
		{"message too big", ws.ErrMessageTooBig, false},
		{"response matching", transport.ErrResponseMatching, false},
		{"rejected", transport.ErrInitializationRejected, false},
		{"event limit", transport.ErrPendingEventsLimit, false},
		{"byte limit", transport.ErrPendingBytesLimit, false},
		{"queue full", ErrReadQueueFull, false},
		{"deadline", context.DeadlineExceeded, true},
		{"EOF", io.EOF, true},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},
		{"closed", net.ErrClosed, true},
		{"DNS timeout", &net.DNSError{IsTimeout: true}, true},
		{"DNS failure", &net.DNSError{IsNotFound: true}, false},
		{"network operation", &net.OpError{Op: "read", Err: errors.New("reset")}, true},
		{"canceled operation", &net.OpError{Op: "read", Err: context.Canceled}, false},
		{"matcher takes precedence", errors.Join(transport.ErrResponseMatching, io.EOF), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryable(tc.err); got != tc.want {
				t.Errorf("isRetryable = %t, want %t", got, tc.want)
			}
			if tc.err != nil && isRetryable(fmt.Errorf("read: %w", tc.err)) != tc.want {
				t.Errorf("wrapped error: want retry=%t", tc.want)
			}
		})
	}
}

func TestIsRetryableHandshake(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{0, true},
		{400, false},
		{401, false},
		{403, false},
		{404, false},
		{408, true},
		{429, true},
		{499, false},
		{500, true},
		{503, true},
		{599, true},
		{600, false},
	} {
		// Only a missing HTTP status should fall back to the underlying EOF.
		err := fmt.Errorf("handshake: %w", &transport.DialError{StatusCode: tc.status, Err: io.EOF})
		if got := isRetryable(err); got != tc.want {
			t.Errorf("status %d: retry=%t, want %t", tc.status, got, tc.want)
		}
	}
}

func TestIsRetryableCloseStatus(t *testing.T) {
	for _, tc := range []struct {
		code ws.StatusCode
		want bool
	}{
		{ws.StatusGoingAway, true},
		{ws.StatusAbnormalClosure, true},
		{ws.StatusInternalError, true},
		{ws.StatusServiceRestart, true},
		{ws.StatusTryAgainLater, true},
		{ws.StatusBadGateway, true},
		{ws.StatusNormalClosure, false},
		{ws.StatusProtocolError, false},
		{ws.StatusPolicyViolation, false},
		{ws.StatusMessageTooBig, false},
		{4001, false},
	} {
		err := fmt.Errorf("read: %w", ws.CloseError{Code: tc.code})
		if got := isRetryable(err); got != tc.want {
			t.Errorf("close %d: retry=%t, want %t", tc.code, got, tc.want)
		}
	}
}

type reconnectTransport func(*http.Request) (*http.Response, error)

func (f reconnectTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func reconnectSource(rt reconnectTransport) *Source {
	opts := transport.DefaultSourceOptions()
	opts.URL = "ws://localhost/events"
	opts.Reconnect = transport.ReconnectOptions{Enabled: true, InitialDelay: time.Second, MaxDelay: 3 * time.Second, MaxAttempts: 4}
	return &Source{options: Options{SourceOptions: opts}, client: &http.Client{Transport: rt}}
}

func TestNewRejectsInvalidReconnect(t *testing.T) {
	ctx, url, accepted := wsutil.NewEndpoint(t)
	opts := Options{SourceOptions: transport.DefaultSourceOptions()}
	opts.URL = url
	opts.Reconnect.Enabled = true
	opts.Reconnect.MaxAttempts = -1
	s, err := New(ctx, opts)
	if s != nil {
		defer s.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "reconnect: max_attempts") {
		t.Fatalf("expected invalid reconnect limit, got %v", err)
	}
	select {
	case peer := <-accepted:
		peer.CloseNow()
		t.Fatal("invalid reconnect policy reached the server")
	default:
	}
}

func TestReconnectStopsBeforeDial(t *testing.T) {
	for _, tc := range []struct {
		name     string
		enabled  bool
		cause    error
		canceled bool
	}{
		{"disabled", false, io.EOF, false},
		{"permanent", true, transport.ErrInitializationRejected, false},
		{"canceled", true, io.EOF, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := reconnectSource(func(*http.Request) (*http.Response, error) {
				t.Fatal("unexpected dial")
				return nil, nil
			})
			s.options.Reconnect.Enabled = tc.enabled
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			want := tc.cause
			if tc.canceled {
				want = errors.New("stopped")
				cancel(want)
			}
			if err := s.reconnect(ctx, tc.cause); !errors.Is(err, want) {
				t.Fatalf("reconnect = %v, want %v", err, want)
			}
		})
	}
}

func TestReconnectBackoffAndStop(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int
		wantTimes []time.Duration
		permanent bool
	}{
		{"single attempt", 1, []time.Duration{time.Second}, false},
		{"exponential with cap", 4, []time.Duration{time.Second, 3 * time.Second, 6 * time.Second, 9 * time.Second}, false},
		{"permanent failure", 4, []time.Duration{time.Second, 3 * time.Second}, true},
		{"unlimited", 0, []time.Duration{time.Second, 3 * time.Second, 6 * time.Second, 9 * time.Second, 12 * time.Second}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var times []time.Duration
				last := io.ErrUnexpectedEOF
				if tc.permanent {
					last = transport.ErrInitializationRejected
				}
				s := reconnectSource(func(*http.Request) (*http.Response, error) {
					times = append(times, time.Since(start))
					if len(times) >= len(tc.wantTimes) {
						return nil, last
					}
					return nil, net.ErrClosed
				})
				s.options.Reconnect.MaxAttempts = tc.limit
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				err := s.reconnect(ctx, io.EOF)
				if !errors.Is(err, last) || strings.Contains(err.Error(), "attempts exhausted") == tc.permanent {
					t.Fatalf("unexpected final error: %v", err)
				}
				if !slices.Equal(times, tc.wantTimes) {
					t.Errorf("attempts at %v, want %v", times, tc.wantTimes)
				}
			})
		})
	}
}

func TestReconnectCancellation(t *testing.T) {
	for _, phase := range []string{"backoff", "dial"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				cause := errors.New("stop reconnect")
				calls := 0
				s := reconnectSource(func(*http.Request) (*http.Response, error) {
					calls++
					cancel(cause)
					return nil, io.EOF
				})
				wantCalls := 1
				if phase == "backoff" {
					wantCalls = 0
					time.AfterFunc(500*time.Millisecond, func() { cancel(cause) })
				}
				err := s.reconnect(ctx, io.EOF)
				if !errors.Is(err, cause) || calls != wantCalls {
					t.Fatalf("got %v after %d calls, want %v after %d", err, calls, cause, wantCalls)
				}
			})
		})
	}
}

func TestNextReconnectsAndResubscribes(t *testing.T) {
	ctx, url, accepted := wsutil.NewEndpoint(t)
	opts := Options{SourceOptions: transport.DefaultSourceOptions(), Initialization: initializationOptions()}
	opts.URL = url
	opts.Reconnect = transport.ReconnectOptions{
		Enabled: true, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 1,
	}
	serve := func(messages []string, status ws.StatusCode) error {
		var peer *ws.Conn
		select {
		case peer = <-accepted:
			defer peer.CloseNow()
		case <-ctx.Done():
			return ctx.Err()
		}
		kind, data, err := peer.Read(ctx)
		if err != nil {
			return err
		}
		if kind != ws.MessageText || string(data) != "subscribe" {
			return fmt.Errorf("unexpected subscription %q (%v)", data, kind)
		}
		for _, msg := range messages {
			if err := peer.Write(ctx, ws.MessageText, []byte(msg)); err != nil {
				return err
			}
		}
		return peer.Close(status, "")
	}
	done := make(chan error, 1)
	go func() {
		if err := serve([]string{"ack", "before"}, ws.StatusServiceRestart); err != nil {
			done <- err
			return
		}
		done <- serve([]string{"pending", "ack", "live"}, ws.StatusNormalClosure)
	}()
	s, err := New(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.SupportsInterruptibleRead() {
		t.Fatal("expected interruptible reads")
	}
	interrupted, cancel := context.WithCancelCause(ctx)
	cause := errors.New("skip this read")
	cancel(cause)
	if _, err := s.Next(interrupted); !errors.Is(err, cause) {
		t.Fatalf("interrupted Next = %v, want %v", err, cause)
	}
	for _, want := range []string{"before", "pending", "live"} {
		ev, err := s.Next(ctx)
		if err != nil || string(ev.Payload) != want {
			t.Fatalf("Next = %q, %v, want %q", ev.Payload, err, want)
		}
	}
	if _, err := s.Next(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("normal close: %v, want EOF", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// Stop the source after the acknowledgment, before connect installs the new reader.
type stopOnAck struct {
	transport.ResponseMatcher
	stop func()
}

func (m stopOnAck) Match(kind ws.MessageType, payload []byte) (bool, error) {
	ok, err := m.ResponseMatcher.Match(kind, payload)
	if ok {
		m.stop()
	}
	return ok, err
}

func TestReconnectInterruptedDuringInitialization(t *testing.T) {
	for _, phase := range []string{"close", "cancel"} {
		t.Run(phase, func(t *testing.T) {
			ctx, url, accepted := wsutil.NewEndpoint(t)
			opts := Options{SourceOptions: transport.DefaultSourceOptions()}
			opts.URL = url
			opts.Reconnect = transport.ReconnectOptions{Enabled: true, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 1}
			s, err := New(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			first := wsutil.WaitForConn(t, ctx, accepted)
			first.CloseNow()
			s.disconnect()
			run, cancel := context.WithCancelCause(ctx)
			defer cancel(nil)
			want := errors.New("stop after acknowledgment")
			stop := func() { cancel(want) }
			if phase == "close" {
				want = net.ErrClosed
				stop = func() {
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			s.options.Initialization = initializationOptions()
			step := &s.options.Initialization.Steps[0]
			step.SuccessMatcher = stopOnAck{step.SuccessMatcher, stop}
			done := make(chan error, 1)
			go func() {
				select {
				case peer := <-accepted:
					defer peer.CloseNow()
					if _, _, err := peer.Read(ctx); err != nil {
						done <- err
						return
					}
					done <- peer.Write(ctx, ws.MessageText, []byte("ack"))
				case <-ctx.Done():
					done <- ctx.Err()
				}
			}()
			reader := s.reader
			err = s.reconnect(run, io.EOF)
			if peerErr := <-done; peerErr != nil {
				t.Fatal(peerErr)
			}
			if !errors.Is(err, want) || s.conn != nil || s.reader != reader {
				t.Fatalf("reconnect = %v, want %v and no replacement connection", err, want)
			}
		})
	}
}

func TestIsRetryableWrappedCertificateErrors(t *testing.T) {
	for _, cause := range []error{
		&tls.CertificateVerificationError{Err: io.EOF},
		x509.UnknownAuthorityError{},
		x509.HostnameError{},
		x509.CertificateInvalidError{},
	} {
		if isRetryable(&net.OpError{Op: "dial", Err: cause}) {
			t.Errorf("unexpected retry for wrapped %T", cause)
		}
	}
}
