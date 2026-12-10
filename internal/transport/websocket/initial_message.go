package websocket

import (
	"fmt"
	"unicode/utf8"

	ws "github.com/coder/websocket"
)

type InitialMessage struct {
	Type    ws.MessageType
	Payload []byte
}

func (m InitialMessage) Validate() error {
	switch m.Type {
	case ws.MessageText:
		if !utf8.Valid(m.Payload) {
			return fmt.Errorf("text message must contain valid UTF-8")
		}

	case ws.MessageBinary:
		// Binary payloads have no encoding restrictions.

	default:
		return fmt.Errorf(
			"unsupported initial message type: %d",
			m.Type,
		)
	}

	return nil
}
