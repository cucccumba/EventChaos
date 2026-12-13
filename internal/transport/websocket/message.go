package websocket

import (
	"fmt"
	"unicode/utf8"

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

func FromEvent(
	ev event.Event,
	defaultType ws.MessageType,
) (ws.MessageType, []byte, error) {
	messageType := defaultType

	if value, exists := ev.Headers[MessageTypeHeader]; exists {
		switch string(value) {
		case "text":
			messageType = ws.MessageText

		case "binary":
			messageType = ws.MessageBinary

		default:
			return 0, nil, fmt.Errorf(
				"unsupported websocket message type",
			)
		}
	}

	switch messageType {
	case ws.MessageText:
		if !utf8.Valid(ev.Payload) {
			return 0, nil, fmt.Errorf(
				"text message must contain valid UTF-8",
			)
		}

	case ws.MessageBinary:
		// Binary payloads have no encoding restrictions.

	default:
		return 0, nil, fmt.Errorf(
			"unsupported default websocket message type: %d",
			messageType,
		)
	}

	return messageType, ev.Payload, nil
}
