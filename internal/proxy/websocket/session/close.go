package session

import (
	"errors"
	"net"

	ws "github.com/coder/websocket"
)

type closeMode uint8

const (
	closeImmediate closeMode = iota
	closeGraceful
)

type closePolicy struct {
	mode     closeMode
	endpoint Endpoint
	code     ws.StatusCode
}

func oppositeEndpoint(
	endpoint Endpoint,
) Endpoint {
	switch endpoint {
	case EndpointDownstream:
		return EndpointUpstream

	case EndpointUpstream:
		return EndpointDownstream
	}

	return ""
}

func isSendableCloseCode(
	code ws.StatusCode,
) bool {
	switch code {
	case 1000, 1001, 1002, 1003,
		1007, 1008, 1009, 1010,
		1011, 1012, 1013, 1014:
		return true
	}

	return code >= 3000 && code <= 4999
}

func selectClosePolicy(
	termination SessionTermination,
) closePolicy {
	policy := closePolicy{
		mode: closeImmediate,
	}

	switch termination.Reason {
	case TerminationNormalClose,
		TerminationUnexpectedClose:

		endpoint := oppositeEndpoint(
			termination.Endpoint,
		)

		if endpoint == "" {
			return policy
		}

		if !isSendableCloseCode(
			termination.CloseCode,
		) {
			return policy
		}

		return closePolicy{
			mode:     closeGraceful,
			endpoint: endpoint,
			code:     termination.CloseCode,
		}
	}

	return policy
}

func gracefulCloseConnection(
	conn *ws.Conn,
	code ws.StatusCode,
) error {
	if conn == nil {
		return nil
	}

	err := conn.Close(code, "")

	if err == nil {
		return nil
	}

	// Ensure the connection is closed even if
	// the graceful handshake failed.
	forceErr := CloseConnection(conn)

	if errors.Is(err, net.ErrClosed) {
		return forceErr
	}

	return errors.Join(err, forceErr)
}

func CloseConnection(conn *ws.Conn) error {
	if conn == nil {
		return nil
	}

	err := conn.CloseNow()

	if errors.Is(err, net.ErrClosed) {
		return nil
	}

	return err
}
