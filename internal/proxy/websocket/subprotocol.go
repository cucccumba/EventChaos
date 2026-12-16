package websocket

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

var ErrSubprotocolMismatch = errors.New(
	"upstream websocket subprotocol does not match downstream",
)

func validateSubprotocols(protocols []string) error {
	seen := make(map[string]struct{}, len(protocols))

	for i, protocol := range protocols {
		if !isValidHeaderName(protocol) {
			return fmt.Errorf(
				"invalid subprotocol at index %d",
				i,
			)
		}

		if _, exists := seen[protocol]; exists {
			return fmt.Errorf(
				"duplicate subprotocol at index %d",
				i,
			)
		}

		seen[protocol] = struct{}{}
	}

	return nil
}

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
