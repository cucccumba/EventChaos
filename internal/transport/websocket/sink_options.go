package websocket

import (
	"errors"

	ws "github.com/coder/websocket"
)

type SinkOptions struct {
	ServerOptions
	MaxIncomingMessageSize int64

	DefaultMessageType ws.MessageType
}

func DefaultSinkOptions() SinkOptions {
	return SinkOptions{
		ServerOptions:          DefaultServerOptions(),
		MaxIncomingMessageSize: 16 << 10,
		DefaultMessageType:     ws.MessageText,
	}
}

func (c SinkOptions) Validate() error {
	if err := c.ServerOptions.Validate(); err != nil {
		return err
	}

	if c.MaxIncomingMessageSize <= 0 {
		return errors.New(
			"max_incoming_message_size must be positive",
		)
	}

	switch c.DefaultMessageType {
	case ws.MessageText, ws.MessageBinary:
	default:
		return errors.New(
			"default_message_type must be text or binary",
		)
	}

	return nil
}
