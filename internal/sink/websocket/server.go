package websocket

import (
	"errors"
	"fmt"
	"net/http"

	ws "github.com/coder/websocket"
)

func (s *Sink) serve() {
	defer close(s.serverDone)

	var err error

	if s.options.TLSConfig != nil {
		err = s.server.ServeTLS(
			s.listener,
			"",
			"",
		)
	} else {
		err = s.server.Serve(
			s.listener,
		)
	}

	if err != nil &&
		!errors.Is(err, http.ErrServerClosed) {
		s.mu.Lock()

		if !s.closed {
			s.serverErr = fmt.Errorf(
				"websocket HTTP server: %w",
				err,
			)
		}

		s.mu.Unlock()
	}
}

func (s *Sink) handleRequest(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.URL.Path != s.options.Path {
		http.NotFound(w, r)
		return
	}

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)

		http.Error(
			w,
			"method not allowed",
			http.StatusMethodNotAllowed,
		)
		return
	}

	s.mu.Lock()

	if s.closed {
		s.mu.Unlock()

		http.Error(
			w,
			"websocket sink is closed",
			http.StatusServiceUnavailable,
		)
		return
	}

	if s.accepting || s.conn != nil {
		s.mu.Unlock()

		http.Error(
			w,
			"websocket client already connected",
			http.StatusConflict,
		)
		return
	}

	s.accepting = true
	s.workers.Add(1)

	s.mu.Unlock()

	defer s.workers.Done()

	conn, err := ws.Accept(
		w,
		r,
		&ws.AcceptOptions{
			OriginPatterns: s.options.OriginPatterns,
		},
	)

	s.mu.Lock()
	s.accepting = false

	if err != nil {
		s.mu.Unlock()
		return
	}

	if s.closed {
		s.mu.Unlock()
		_ = conn.CloseNow()
		return
	}

	conn.SetReadLimit(
		s.options.MaxIncomingMessageSize,
	)

	s.conn = conn

	s.workers.Add(1)

	go s.readLoop(conn)

	close(s.clientReady)

	s.mu.Unlock()
}
