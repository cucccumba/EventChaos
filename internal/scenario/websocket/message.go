package websocket

import (
	"encoding/base64"
	"errors"
	"unicode/utf8"

	"github.com/cucccumba/eventchaos/internal/scenario/params"
)

type MessageType string

const (
	MessageText   MessageType = "text"
	MessageBinary MessageType = "binary"
)

type MessageConfig struct {
	Type    MessageType
	Payload []byte
}

func validateMessage(
	parameters map[string]any,
) (MessageConfig, error) {
	var cfg MessageConfig

	if err := params.ValidateParams(
		parameters,
		"type",
		"payload",
	); err != nil {
		return cfg, err
	}

	messageType, err := params.StringParam(
		parameters,
		"type",
		"text",
	)
	if err != nil {
		return cfg, err
	}

	if _, exists := parameters["payload"]; !exists {
		return cfg, errors.New("payload is required")
	}

	payload, err := params.StringParam(
		parameters,
		"payload",
		"",
	)
	if err != nil {
		return cfg, err
	}

	cfg.Type = MessageType(messageType)

	switch cfg.Type {
	case MessageText:
		if !utf8.ValidString(payload) {
			return cfg, errors.New(
				"text payload must contain valid UTF-8",
			)
		}

		cfg.Payload = []byte(payload)

	case MessageBinary:
		data, err := base64.StdEncoding.DecodeString(
			payload,
		)
		if err != nil {
			return cfg, errors.New(
				"binary payload must be valid base64",
			)
		}

		cfg.Payload = data

	default:
		return cfg, errors.New(
			"unsupported message type",
		)
	}

	return cfg, nil
}
