package websocket

import (
	"fmt"

	ws "github.com/coder/websocket"

	"github.com/cucccumba/eventchaos/internal/event"
)

const MessageTypeHeader = "eventchaos.websocket.message_type"

func ToEvent(
	messageType ws.MessageType,
	payload []byte,
) (event.Event, error) {
	var value string

	switch messageType {
	case ws.MessageText:
		value = "text"

	case ws.MessageBinary:
		value = "binary"

	default:
		return event.Event{}, fmt.Errorf(
			"unsupported websocket message type: %d",
			messageType,
		)
	}

	return event.Event{
		Payload: payload,
		Headers: map[string][]byte{
			MessageTypeHeader: []byte(value),
		},
	}, nil
}
