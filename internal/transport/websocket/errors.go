package websocket

import "errors"

var (
	ErrInitializationRejected = errors.New(
		"initialization rejected",
	)

	ErrPendingEventsLimit = errors.New(
		"pending event count limit exceeded",
	)

	ErrPendingBytesLimit = errors.New(
		"pending payload size limit exceeded",
	)

	ErrResponseMatching = errors.New(
		"response matching failed",
	)
)
