package websocket

import (
	"context"
	"testing"
	"time"

	ws "github.com/coder/websocket"
)

func TestIsSendableCloseCode(t *testing.T) {
	tests := []struct {
		code ws.StatusCode
		want bool
	}{
		{1000, true},
		{1001, true},
		{1002, true},
		{1005, false},
		{1006, false},
		{1009, true},
		{1011, true},
		{1015, false},
		{3000, true},
		{4001, true},
		{4999, true},
		{5000, false},
		{-1, false},
	}

	for _, tt := range tests {
		if actual := isSendableCloseCode(
			tt.code,
		); actual != tt.want {
			t.Errorf(
				"code %d: got %v, want %v",
				tt.code,
				actual,
				tt.want,
			)
		}
	}
}

func TestSelectClosePolicy(t *testing.T) {
	tests := []struct {
		name        string
		termination SessionTermination
		want        closePolicy
	}{
		{
			name: "upstream normal close",
			termination: SessionTermination{
				Reason:    TerminationNormalClose,
				Endpoint:  EndpointUpstream,
				CloseCode: ws.StatusNormalClosure,
			},
			want: closePolicy{
				mode:     closeGraceful,
				endpoint: EndpointDownstream,
				code:     ws.StatusNormalClosure,
			},
		},
		{
			name: "downstream going away",
			termination: SessionTermination{
				Reason:    TerminationNormalClose,
				Endpoint:  EndpointDownstream,
				CloseCode: ws.StatusGoingAway,
			},
			want: closePolicy{
				mode:     closeGraceful,
				endpoint: EndpointUpstream,
				code:     ws.StatusGoingAway,
			},
		},
		{
			name: "application close",
			termination: SessionTermination{
				Reason:    TerminationUnexpectedClose,
				Endpoint:  EndpointUpstream,
				CloseCode: 4001,
			},
			want: closePolicy{
				mode:     closeGraceful,
				endpoint: EndpointDownstream,
				code:     4001,
			},
		},
		{
			name: "abnormal closure",
			termination: SessionTermination{
				Reason:    TerminationUnexpectedClose,
				Endpoint:  EndpointUpstream,
				CloseCode: 1006,
			},
			want: closePolicy{
				mode: closeImmediate,
			},
		},
		{
			name: "transformer failure",
			termination: SessionTermination{
				Reason: TerminationTransformerFailure,
			},
			want: closePolicy{
				mode: closeImmediate,
			},
		},
		{
			name: "proxy closed",
			termination: SessionTermination{
				Reason: TerminationProxyClosed,
			},
			want: closePolicy{
				mode: closeImmediate,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := selectClosePolicy(
				tt.termination,
			)

			if actual != tt.want {
				t.Fatalf(
					"policy = %+v, want %+v",
					actual,
					tt.want,
				)
			}
		})
	}
}

func TestProxyNormalClosePropagation(
	t *testing.T,
) {
	tests := []struct {
		name     string
		endpoint Endpoint
		code     ws.StatusCode
	}{
		{
			name:     "upstream normal closure",
			endpoint: EndpointUpstream,
			code:     ws.StatusNormalClosure,
		},
		{
			name:     "downstream normal closure",
			endpoint: EndpointDownstream,
			code:     ws.StatusNormalClosure,
		},
		{
			name:     "upstream going away",
			endpoint: EndpointUpstream,
			code:     ws.StatusGoingAway,
		},
		{
			name:     "downstream going away",
			endpoint: EndpointDownstream,
			code:     ws.StatusGoingAway,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				t.Context(),
				15*time.Second,
			)
			defer cancel()

			client, peer, done :=
				newChaosProxy(t, ctx, nil)

			// Ensure the session is running.
			payload := []byte("ready")

			writeMessage(
				t, ctx, client,
				ws.MessageText, payload,
			)

			assertMessage(
				t, ctx, peer,
				ws.MessageText, payload,
			)

			initiator := peer
			receiver := client

			if tt.endpoint == EndpointDownstream {
				initiator = client
				receiver = peer
			}

			closeDone := make(chan error, 1)

			go func() {
				closeDone <- initiator.Close(
					tt.code,
					"original reason",
				)
			}()

			_, _, err := receiver.Read(ctx)

			if actual := ws.CloseStatus(err); actual != tt.code {
				t.Fatalf(
					"close status = %v, want %v; error: %v",
					actual,
					tt.code,
					err,
				)
			}

			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf(
						"initiator close failed: %v",
						err,
					)
				}

			case <-ctx.Done():
				t.Fatal("close handshake did not finish")
			}

			select {
			case result := <-done:
				if result.err != nil {
					t.Fatalf(
						"expected successful termination, got %v",
						result.err,
					)
				}

				termination :=
					result.stats.Termination

				if !termination.IsNormal() {
					t.Fatalf(
						"unexpected termination: %+v",
						termination,
					)
				}

				if termination.Endpoint != tt.endpoint {
					t.Fatal("unexpected endpoint")
				}

				if termination.CloseCode != tt.code {
					t.Fatal("unexpected close code")
				}

			case <-ctx.Done():
				t.Fatal("proxy did not stop")
			}
		})
	}
}

func TestProxyApplicationClosePropagation(
	t *testing.T,
) {
	ctx, cancel := context.WithTimeout(
		t.Context(),
		15*time.Second,
	)
	defer cancel()

	client, peer, done :=
		newChaosProxy(t, ctx, nil)

	const code ws.StatusCode = 4001

	closeDone := make(chan error, 1)

	go func() {
		closeDone <- peer.Close(
			code,
			"application error",
		)
	}()

	_, _, err := client.Read(ctx)

	if ws.CloseStatus(err) != code {
		t.Fatalf(
			"unexpected close status: %v",
			err,
		)
	}

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}

	case <-ctx.Done():
		t.Fatal("close handshake did not finish")
	}

	select {
	case result := <-done:
		if result.err == nil {
			t.Fatal("expected application close error")
		}

		if ws.CloseStatus(result.err) != code {
			t.Fatal("original close status was lost")
		}

		termination := result.stats.Termination

		if termination.Reason !=
			TerminationUnexpectedClose {
			t.Fatalf(
				"unexpected termination: %+v",
				termination,
			)
		}

		if termination.Endpoint != EndpointUpstream {
			t.Fatal("unexpected endpoint")
		}

		if termination.CloseCode != code {
			t.Fatal("unexpected close code")
		}

	case <-ctx.Done():
		t.Fatal("proxy did not stop")
	}
}
