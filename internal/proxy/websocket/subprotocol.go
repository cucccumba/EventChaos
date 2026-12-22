package websocket

import (
	"errors"
	"net/http"
	"slices"
	"strings"
)

var ErrSubprotocolMismatch = errors.New(
	"upstream websocket subprotocol does not match downstream",
)

func offeredSubprotocols(headers http.Header) []string {
	var protocols []string

	for _, value := range headers.Values(
		"Sec-WebSocket-Protocol",
	) {
		for _, protocol := range strings.Split(value, ",") {
			protocol = strings.TrimSpace(protocol)

			if protocol != "" {
				protocols = append(
					protocols,
					protocol,
				)
			}
		}
	}

	return protocols
}

func selectSubprotocol(
	supported []string,
	offered []string,
) string {
	for _, protocol := range supported {
		if slices.Contains(offered, protocol) {
			return protocol
		}
	}

	return ""
}
