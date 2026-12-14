package websocket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ws "github.com/coder/websocket"

	transport "github.com/cucccumba/eventchaos/internal/transport/websocket"
)

func TestProxyConcurrentBidirectionalForwarding(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		10*time.Second,
	)
	defer cancel()

	_, client, peer, done := newActiveProxy(t, ctx)

	const messageCount = 100

	errs := make(chan error, 2)

	exchange := func(
		conn *ws.Conn,
		sendPrefix string,
		receivePrefix string,
	) {
		for i := 0; i < messageCount; i++ {
			payload := fmt.Appendf(nil, "%s-%d", sendPrefix, i)

			if err := conn.Write(
				ctx,
				ws.MessageText,
				payload,
			); err != nil {
				errs <- err
				return
			}

			kind, received, err := conn.Read(ctx)
			if err != nil {
				errs <- err
				return
			}

			expected := fmt.Appendf(nil, "%s-%d", receivePrefix, i)

			if kind != ws.MessageText ||
				!bytes.Equal(received, expected) {
				errs <- fmt.Errorf(
					"received %q, expected %q",
					received,
					expected,
				)
				return
			}
		}

		errs <- nil
	}

	go exchange(client, "client", "server")
	go exchange(peer, "server", "client")

	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}

		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyIndependentPingPong(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	_, client, peer, done := newActiveProxy(t, ctx)

	// Start control-frame processing on both peers.
	client.CloseRead(ctx)
	peer.CloseRead(ctx)

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("downstream ping failed: %v", err)
	}

	if err := peer.Ping(ctx); err != nil {
		t.Fatalf("upstream ping failed: %v", err)
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}

	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not stop")
	}
}

func TestProxyMessageSizeLimit(t *testing.T) {
	for _, direction := range []Direction{
		DownstreamToUpstream,
		UpstreamToDownstream,
	} {
		t.Run(string(direction), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			_, client, peer, done :=
				newActiveProxyWithOptions(
					t,
					ctx,
					func(o *Options) {
						o.Downstream.MaxMessageSize = 64
						o.Upstream.MaxMessageSize = 64
					},
				)

			sender := client

			if direction == UpstreamToDownstream {
				sender = peer
			}

			payload := make([]byte, 128)

			if err := sender.Write(
				ctx,
				ws.MessageBinary,
				payload,
			); err != nil {
				t.Fatal(err)
			}

			select {
			case err := <-done:
				if !errors.Is(err, ws.ErrMessageTooBig) {
					t.Fatalf(
						"expected message size error, got %v",
						err,
					)
				}

			case <-ctx.Done():
				t.Fatal("proxy did not stop")
			}
		})
	}
}

func TestProxyReadBufferOverflow(t *testing.T) {
	for _, direction := range []Direction{
		DownstreamToUpstream,
		UpstreamToDownstream,
	} {
		t.Run(string(direction), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			_, client, peer, done :=
				newActiveProxyWithOptions(
					t,
					ctx,
					func(o *Options) {
						limits := transport.ReadBufferLimits{
							MaxEvents: 16,
							MaxBytes:  32,
						}

						o.Downstream.ReadBuffer = limits
						o.Upstream.ReadBuffer = limits
					},
				)

			sender := client

			if direction == UpstreamToDownstream {
				sender = peer
			}

			if err := sender.Write(
				ctx,
				ws.MessageBinary,
				make([]byte, 64),
			); err != nil {
				t.Fatal(err)
			}

			select {
			case err := <-done:
				if !errors.Is(
					err,
					transport.ErrReadQueueFull,
				) {
					t.Fatalf(
						"expected queue overflow, got %v",
						err,
					)
				}

			case <-ctx.Done():
				t.Fatal("proxy did not stop after overflow")
			}
		})
	}
}

func TestProxyUnexpectedDisconnect(t *testing.T) {
	for _, direction := range []Direction{
		DownstreamToUpstream,
		UpstreamToDownstream,
	} {
		t.Run(string(direction), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				5*time.Second,
			)
			defer cancel()

			_, client, peer, done :=
				newActiveProxy(t, ctx)

			disconnected := client
			remaining := peer

			if direction == UpstreamToDownstream {
				disconnected = peer
				remaining = client
			}

			if err := disconnected.CloseNow(); err != nil {
				t.Fatal(err)
			}

			select {
			case err := <-done:
				if err == nil {
					t.Fatal("expected disconnect error")
				}

				if errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("proxy stopped only after timeout")
				}

			case <-ctx.Done():
				t.Fatal("proxy did not stop after disconnect")
			}

			_, _, err := remaining.Read(ctx)

			if err == nil {
				t.Fatal("remaining connection is still open")
			}

			if ctx.Err() != nil {
				t.Fatal("connection did not close before deadline")
			}
		})
	}
}

func TestProxyConcurrentClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	defer cancel()

	proxy, _, _, done := newActiveProxy(t, ctx)

	const workers = 10

	var wg sync.WaitGroup

	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			errs <- proxy.Close()
		}()
	}

	closed := make(chan struct{})

	go func() {
		wg.Wait()
		close(errs)
		close(closed)
	}()

	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("concurrent Close did not complete")
	}

	for err := range errs {
		if err != nil {
			t.Errorf("close failed: %v", err)
		}
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrProxyClosed) {
			t.Fatalf(
				"expected ErrProxyClosed, got %v",
				err,
			)
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}
}
