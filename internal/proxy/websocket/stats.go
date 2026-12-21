package websocket

import (
	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/proxy"
	"github.com/cucccumba/eventchaos/internal/proxy/websocket/session"
)

type ProxyStats = proxy.Stats
type DirectionStats = proxy.DirectionStats

type CloseStatus ws.StatusCode

func (s CloseStatus) CloseCode() int { return int(s) }

func terminationStats(t session.SessionTermination) proxy.Termination {
	result := proxy.Termination{
		Phase:     t.Phase,
		Reason:    t.Reason,
		Direction: t.Direction,
		Endpoint:  t.Endpoint,
		Operation: t.Operation,
		Err:       t.Err,
	}
	if t.CloseCode > 0 {
		result.Transport = CloseStatus(t.CloseCode)
	}
	return result
}

func setResult(s *DirectionStats, result session.DirectionResult) {
	s.Stats = result.Stats
	s.DiscardedReadEvents = result.Discarded.Events
	s.DiscardedReadBytes = result.Discarded.Bytes
}
