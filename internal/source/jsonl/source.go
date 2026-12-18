package jsonl

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/cucccumba/eventchaos/internal/event"
)

type Source struct {
	scanner *bufio.Scanner
	line    int
}

func New(reader io.Reader, maxEventSize int) *Source {
	scanner := bufio.NewScanner(reader)

	scanner.Buffer(
		make([]byte, min(64*1024, maxEventSize)),
		maxEventSize,
	)

	return &Source{
		scanner: scanner,
	}
}

func (s *Source) Next(
	ctx context.Context,
) (event.Event, error) {
	if ctx.Err() != nil {
		return event.Event{}, context.Cause(ctx)
	}

	if !s.scanner.Scan() {
		if err := s.scanner.Err(); err != nil {
			return event.Event{}, err
		}

		return event.Event{}, io.EOF
	}

	s.line++

	payload := append([]byte(nil), s.scanner.Bytes()...)

	if !json.Valid(payload) {
		return event.Event{}, fmt.Errorf(
			"invalid JSON at line %d", s.line,
		)
	}

	return event.Event{
		Payload: payload,
	}, nil
}
