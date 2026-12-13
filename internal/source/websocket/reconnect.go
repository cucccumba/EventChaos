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

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/retry"
	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

type dialError struct {
	StatusCode int
	Err        error
}

func (e *dialError) Error() string {
	// HTTP client errors may include credentials from the request URL.
	if e.StatusCode != 0 {
		return fmt.Sprintf("dial websocket: HTTP %d", e.StatusCode)
	}
	return "dial websocket: connection failed"
}

func (e *dialError) Unwrap() error {
	return e.Err
}

func isRetryable(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, context.Canceled) ||
		errors.Is(err, ws.ErrMessageTooBig) ||
		errors.Is(err, transport.ErrResponseMatching) ||
		errors.Is(err, transport.ErrInitializationRejected) ||
		errors.Is(err, transport.ErrPendingEventsLimit) ||
		errors.Is(err, transport.ErrPendingBytesLimit) {
		return false
	}

	var verification *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var invalidCert x509.CertificateInvalidError
	if errors.As(err, &verification) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostname) || errors.As(err, &invalidCert) {
		return false
	}

	var handshake *dialError

	if errors.As(err, &handshake) && handshake.StatusCode != 0 {
		return handshake.StatusCode ==
			http.StatusTooManyRequests ||
			handshake.StatusCode ==
				http.StatusRequestTimeout ||
			handshake.StatusCode >= 500 &&
				handshake.StatusCode <= 599
	}

	switch ws.CloseStatus(err) {
	case ws.StatusGoingAway,
		ws.StatusAbnormalClosure,
		ws.StatusInternalError,
		ws.StatusServiceRestart,
		ws.StatusTryAgainLater,
		ws.StatusBadGateway:
		return true

	case -1:
		// Not a WebSocket close error.

	default:
		return false
	}

	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) {
		return true
	}

	var netErr net.Error

	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}

	var opErr *net.OpError

	return errors.As(err, &opErr)
}

func (s *Source) reconnect(
	ctx context.Context,
	cause error,
) error {
	options := s.options.Reconnect

	if !options.Enabled || !isRetryable(cause) {
		return cause
	}

	backoff := retry.NewBackoff(
		options.InitialDelay,
		options.MaxDelay,
		options.Jitter,
	)

	lastErr := cause

	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		if options.MaxAttempts > 0 &&
			attempt >= options.MaxAttempts {
			return fmt.Errorf(
				"reconnect attempts exhausted: %w",
				lastErr,
			)
		}

		if err := retry.Wait(
			ctx,
			backoff.Next(),
		); err != nil {
			return err
		}

		err := s.connect(ctx)

		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if !isRetryable(err) {
			return err
		}

		lastErr = err
	}
}
