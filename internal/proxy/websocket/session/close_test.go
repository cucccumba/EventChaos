package session

import (
	"testing"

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
