package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	ws "github.com/coder/websocket"
	"github.com/cucccumba/eventchaos/internal/engine"
	"github.com/cucccumba/eventchaos/internal/scenario"
	"github.com/cucccumba/eventchaos/internal/testutil/wsutil"
)

type scheduleProxyTest struct {
	ctx    context.Context
	cancel context.CancelFunc

	client   *ws.Conn
	upstream *ws.Conn

	done chan executionResult
}

func startScheduleProxy(
	t *testing.T,
	directions string,
) *scheduleProxyTest {
	t.Helper()
	cfg, accepted := prepareScheduleProxy(t, directions)
	return startValidatedScheduleProxy(t, cfg, accepted)
}

func prepareScheduleProxy(
	t *testing.T,
	directions string,
) (*scenario.ValidatedScenario, <-chan *ws.Conn) {
	t.Helper()

	url, accepted := wsutil.NewServer(t)

	raw := fmt.Sprintf(`
version: 1
name: scheduled-websocket-proxy
seed: 42

proxy:
  type: websocket

  upstream:
    url: %q

  downstream:
    listen_address: "127.0.0.1:0"

%s
`, url, directions)

	definition, err := scenario.Decode(
		strings.NewReader(raw),
	)
	if err != nil {
		t.Fatal(err)
	}

	cfg, err := definition.Validate()
	if err != nil {
		t.Fatal(err)
	}
	return cfg, accepted
}

func startValidatedScheduleProxy(
	t *testing.T,
	cfg *scenario.ValidatedScenario,
	accepted <-chan *ws.Conn,
) *scheduleProxyTest {
	t.Helper()
	ctx, timeout := context.WithTimeout(
		t.Context(),
		5*time.Second,
	)
	t.Cleanup(timeout)

	runCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)

	listening := make(chan string, 1)
	done := make(chan executionResult, 1)

	go func() {
		result, err := ExecuteWithOptions(
			runCtx,
			cfg,
			io.Discard,
			Options{
				OnProxyListening: func(url string) error {
					listening <- url
					return nil
				},
			},
		)

		done <- executionResult{
			Result: result,
			Err:    err,
		}
	}()

	var endpoint string

	select {
	case endpoint = <-listening:
	case early := <-done:
		t.Fatalf("proxy exited before listening: %v", early.Err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	client, _, err := ws.Dial(ctx, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		client.CloseNow()
	})

	upstream := wsutil.WaitForConn(t, ctx, accepted)

	t.Cleanup(func() {
		upstream.CloseNow()
	})

	return &scheduleProxyTest{
		ctx:      ctx,
		cancel:   cancel,
		client:   client,
		upstream: upstream,
		done:     done,
	}
}

func (p *scheduleProxyTest) send(
	t *testing.T,
	conn *ws.Conn,
	messages ...string,
) {
	t.Helper()

	for _, msg := range messages {
		if err := conn.Write(
			p.ctx,
			ws.MessageText,
			[]byte(msg),
		); err != nil {
			t.Fatalf("write %q: %v", msg, err)
		}
	}
}

func (p *scheduleProxyTest) receive(
	t *testing.T,
	conn *ws.Conn,
	count int,
) []string {
	t.Helper()

	messages := make([]string, 0, count)

	for i := range count {
		messageType, payload, err := conn.Read(p.ctx)
		if err != nil {
			t.Fatalf("read message %d: %v", i, err)
		}

		if messageType != ws.MessageText {
			t.Fatalf(
				"message %d: unexpected type %v",
				i,
				messageType,
			)
		}

		messages = append(messages, string(payload))
	}

	return messages
}

func (p *scheduleProxyTest) expect(
	t *testing.T,
	conn *ws.Conn,
	want ...string,
) {
	t.Helper()

	got := p.receive(t, conn, len(want))

	if !slices.Equal(got, want) {
		t.Fatalf("received %v, want %v", got, want)
	}
}

func (p *scheduleProxyTest) stop(
	t *testing.T,
) Result {
	t.Helper()

	p.cancel()

	execution := waitExecution(t, p.ctx, p.done)

	if !errors.Is(execution.Err, context.Canceled) {
		t.Fatalf(
			"unexpected proxy error: %v",
			execution.Err,
		)
	}

	result := execution.Result

	if result.ProxyStats == nil {
		t.Fatal("missing proxy statistics")
	}

	if !result.ProxyStats.SessionStarted {
		t.Fatal("proxy session was not started")
	}

	return result
}

func TestScheduleProxyPassthrough(t *testing.T) {
	p := startScheduleProxy(t, "")

	p.send(t, p.client, "A", "B", "C")
	p.expect(t, p.upstream, "A", "B", "C")

	p.send(t, p.upstream, "X", "Y")
	p.expect(t, p.client, "X", "Y")

	result := p.stop(t)

	forward := result.ProxyStats.DownstreamToUpstream.Stats
	reverse := result.ProxyStats.UpstreamToDownstream.Stats

	if forward.InputEvents != 3 ||
		forward.PublishedEvents != 3 {
		t.Errorf("unexpected forward stats: %+v", forward)
	}

	if reverse.InputEvents != 2 ||
		reverse.PublishedEvents != 2 {
		t.Errorf("unexpected reverse stats: %+v", reverse)
	}
}

const sessionDuplicateDirection = `
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 1
          max_events: 2
`

func checkFullDuplicateSession(t *testing.T, p *scheduleProxyTest) {
	t.Helper()
	p.send(t, p.client, "A", "B", "C", "D")
	p.expect(t, p.upstream, "A", "B", "B", "C", "C", "D")

	stats := p.stop(t).ProxyStats.DownstreamToUpstream.Stats
	checkScheduledStats(t, stats, 4, 6, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 2 || tr.ScheduleSkippedEvents != 2 ||
		tr.InputEvents != 2 || tr.OutputEvents != 4 || tr.AddedEvents != 2 {
		t.Errorf("unexpected duplicate stats: %+v", tr)
	}
}

func TestScheduleProxyFreshEventSchedulePerSession(t *testing.T) {
	cfg, accepted := prepareScheduleProxy(t, sessionDuplicateDirection)
	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			p := startValidatedScheduleProxy(t, cfg, accepted)
			checkFullDuplicateSession(t, p)
		})
	}
}

func TestScheduleProxyFreshTimedSchedulePerSession(t *testing.T) {
	cfg, accepted := prepareScheduleProxy(t, idleReorderDirection)
	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			p := startValidatedScheduleProxy(t, cfg, accepted)
			p.send(t, p.upstream, "A", "B", "C")
			p.expectReordered(t, p.client, "A", "B", "C")
			p.send(t, p.upstream, "D")
			p.expect(t, p.client, "D")

			stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
			checkIdleReorderStats(t, stats, 3, 1, 3)
		})
	}
}

func TestScheduleProxyFreshScheduleAfterEarlyCancellation(t *testing.T) {
	cfg, accepted := prepareScheduleProxy(t, sessionDuplicateDirection)
	first := startValidatedScheduleProxy(t, cfg, accepted)
	first.send(t, first.client, "A", "B")
	first.expect(t, first.upstream, "A", "B", "B")

	stats := first.stop(t).ProxyStats.DownstreamToUpstream.Stats
	checkScheduledStats(t, stats, 2, 3, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "active" ||
		tr.ScheduleAllowedEvents != 1 || tr.ScheduleSkippedEvents != 1 ||
		tr.InputEvents != 1 || tr.OutputEvents != 2 || tr.AddedEvents != 1 {
		t.Errorf("unexpected duplicate stats at cancellation: %+v", tr)
	}

	second := startValidatedScheduleProxy(t, cfg, accepted)
	checkFullDuplicateSession(t, second)
}

func TestScheduleProxyForwardDuplicate(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 2
`)
	p.send(t, p.client, "A", "B", "C", "D", "E")
	p.expect(t, p.upstream, "A", "B", "C", "C", "D", "D", "E")

	result := p.stop(t)
	stats := result.ProxyStats.DownstreamToUpstream.Stats
	checkScheduledStats(t, stats, 5, 7, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 2 || tr.ScheduleSkippedEvents != 3 ||
		tr.InputEvents != 2 || tr.OutputEvents != 4 || tr.AddedEvents != 2 {
		t.Errorf("unexpected forward duplicate stats: %+v", tr)
	}
}

func TestScheduleProxyReverseDrop(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1
        schedule:
          start_after_events: 1
          max_events: 3
`)
	p.send(t, p.upstream, "A", "B", "C", "D", "E", "F")
	p.expect(t, p.client, "A", "E", "F")

	result := p.stop(t)
	stats := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 6, 3, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 3 || tr.ScheduleSkippedEvents != 3 ||
		tr.InputEvents != 3 || tr.OutputEvents != 0 || tr.RemovedEvents != 3 {
		t.Errorf("unexpected reverse drop stats: %+v", tr)
	}
}

func TestScheduleProxyBidirectional(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 1
          max_events: 2

  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 1
`)
	p.send(t, p.client, "A", "B", "C", "D")
	p.expect(t, p.upstream, "A", "B", "B", "C", "C", "D")
	p.send(t, p.upstream, "1", "2", "3", "4")
	p.expect(t, p.client, "1", "2", "4")

	result := p.stop(t)
	forward := result.ProxyStats.DownstreamToUpstream.Stats
	reverse := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, forward, 4, 6, 1)
	checkScheduledStats(t, reverse, 4, 3, 1)
	duplicate := forward.Transformers[0]
	if !duplicate.Scheduled || duplicate.ScheduleState != "expired" ||
		duplicate.ScheduleAllowedEvents != 2 || duplicate.ScheduleSkippedEvents != 2 ||
		duplicate.AddedEvents != 2 || duplicate.RemovedEvents != 0 {
		t.Errorf("unexpected forward duplicate stats: %+v", duplicate)
	}
	drop := reverse.Transformers[0]
	if !drop.Scheduled || drop.ScheduleState != "expired" ||
		drop.ScheduleAllowedEvents != 1 || drop.ScheduleSkippedEvents != 3 ||
		drop.AddedEvents != 0 || drop.RemovedEvents != 1 {
		t.Errorf("unexpected reverse drop stats: %+v", drop)
	}
}

const timedNotificationSchedule = `
        schedule:
          start_after: 500ms
          duration: 1s` + notificationWhen

func (p *scheduleProxyTest) sendTimedPair(t *testing.T, ticker *time.Ticker, id int) (string, time.Time) {
	t.Helper()
	if id > 1 {
		select {
		case <-ticker.C:
		case <-p.ctx.Done():
			t.Fatalf("waiting to send pair %d: %v", id, p.ctx.Err())
		}
	}
	n := notificationMessage(id)
	sent := time.Now()
	p.send(t, p.upstream, n, pongMessage)
	return n, sent
}

func checkTimedNotificationStats(t *testing.T, stats engine.Stats, total, published uint64) engine.TransformerStats {
	t.Helper()
	checkScheduledStats(t, stats, total*2, published, 1)
	tr := stats.Transformers[0]
	// The notification and its pong can land on opposite sides of a deadline.
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents+tr.ScheduleSkippedEvents != total*2 ||
		!tr.Conditional || tr.MatchedEvents+tr.SkippedEvents != tr.ScheduleAllowedEvents ||
		tr.InputEvents != tr.MatchedEvents {
		t.Errorf("inconsistent schedule and matcher stats: %+v", tr)
	}
	return tr
}

func TestScheduleProxyTimedDropRecovery(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1`+timedNotificationSchedule)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var warmup, dropped, recovered uint64
	for id := 1; recovered < 3; id++ {
		n, _ := p.sendTimedPair(t, ticker, id)
		switch first := p.receive(t, p.client, 1)[0]; first {
		case n:
			p.expect(t, p.client, pongMessage)
			if dropped == 0 {
				warmup++
			} else {
				recovered++
			}
		case pongMessage:
			if recovered > 0 {
				t.Fatalf("notification %d dropped after recovery", id)
			}
			dropped++
		default:
			t.Fatalf("unexpected message for pair %d: %q", id, first)
		}
	}
	if warmup == 0 || dropped == 0 || recovered != 3 {
		t.Fatalf("warmup=%d dropped=%d recovered=%d", warmup, dropped, recovered)
	}

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	total := warmup + dropped + recovered
	tr := checkTimedNotificationStats(t, stats, total, total*2-dropped)
	if tr.MatchedEvents != dropped || tr.OutputEvents != 0 || tr.RemovedEvents != dropped {
		t.Errorf("observed %d drops, got %+v", dropped, tr)
	}
}

func TestScheduleProxyTimedDuplicateRecovery(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1`+timedNotificationSchedule)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var warmup, duplicated, recovered uint64
	for id := 1; recovered < 3; id++ {
		n, _ := p.sendTimedPair(t, ticker, id)
		p.expect(t, p.client, n)
		switch second := p.receive(t, p.client, 1)[0]; second {
		case pongMessage:
			if duplicated == 0 {
				warmup++
			} else {
				recovered++
			}
		case n:
			if recovered > 0 {
				t.Fatalf("notification %d duplicated after recovery", id)
			}
			p.expect(t, p.client, pongMessage)
			duplicated++
		default:
			t.Fatalf("unexpected message for pair %d: %q", id, second)
		}
	}
	if warmup == 0 || duplicated == 0 || recovered != 3 {
		t.Fatalf("warmup=%d duplicated=%d recovered=%d", warmup, duplicated, recovered)
	}

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	total := warmup + duplicated + recovered
	tr := checkTimedNotificationStats(t, stats, total, total*2+duplicated)
	if tr.MatchedEvents != duplicated || tr.OutputEvents != 2*duplicated || tr.AddedEvents != duplicated {
		t.Errorf("observed %d duplicates, got %+v", duplicated, tr)
	}
}

func TestScheduleProxyTimedReorderRecovery(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 100`+timedNotificationSchedule)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var warmup, total uint64
	var buffered []string
	for {
		total++
		n, _ := p.sendTimedPair(t, ticker, int(total))
		first := p.receive(t, p.client, 1)[0]
		if first == pongMessage {
			buffered = append(buffered, n)
			continue
		}
		if len(buffered) == 0 {
			if first != n {
				t.Fatalf("got %q, want %q", first, n)
			}
			p.expect(t, p.client, pongMessage)
			warmup++
			continue
		}

		// Expiration can flush the current notification along with the previous ones.
		got := append([]string{first}, p.receive(t, p.client, len(buffered))...)
		p.expect(t, p.client, pongMessage)
		want := append(slices.Clone(buffered), n)
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("at expiration got %v, want %v", got, want)
		}
		break
	}
	for range 3 {
		total++
		n, _ := p.sendTimedPair(t, ticker, int(total))
		p.expect(t, p.client, n, pongMessage)
	}
	if warmup == 0 || len(buffered) == 0 {
		t.Fatalf("warmup=%d buffered=%d", warmup, len(buffered))
	}

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	tr := checkTimedNotificationStats(t, stats, total, total*2)
	count := uint64(len(buffered))
	if (tr.InputEvents != count && tr.InputEvents != count+1) ||
		tr.OutputEvents != tr.InputEvents || tr.BufferedEvents != 0 || tr.FlushErrors != 0 {
		t.Errorf("observed %d buffered notifications before expiration, got %+v", count, tr)
	}
}

func TestScheduleProxyTimedSyncDelayRecovery(t *testing.T) {
	earliestStart := time.Now()
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: sync_delay
        probability: 1
        min_delay: 25ms
        max_delay: 25ms`+timedNotificationSchedule)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	// The engine starts between proxy setup and receipt of the first notification.
	// Count only notifications known to fall entirely within one phase.
	var latestStart time.Time
	var warmup, active, recovered, total uint64
	for id := 1; recovered < 3; id++ {
		n, sent := p.sendTimedPair(t, ticker, id)
		p.expect(t, p.client, n)
		received := time.Now()
		p.expect(t, p.client, pongMessage)
		total++
		if id == 1 {
			latestStart = received
		}
		switch {
		case received.Before(earliestStart.Add(500 * time.Millisecond)):
			warmup++
		case sent.After(latestStart.Add(1500 * time.Millisecond)):
			recovered++
		case sent.After(latestStart.Add(500*time.Millisecond)) && received.Before(earliestStart.Add(1500*time.Millisecond)):
			if elapsed := received.Sub(sent); elapsed < 25*time.Millisecond {
				t.Fatalf("notification %d delivered too early: %v", id, elapsed)
			}
			active++
		}
	}
	if warmup == 0 || active == 0 {
		t.Fatalf("warmup=%d active=%d recovered=%d", warmup, active, recovered)
	}

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	tr := checkTimedNotificationStats(t, stats, total, total*2)
	if tr.DelayedEvents < active || tr.DelayedEvents > total-warmup-recovered ||
		tr.DelayedEvents != tr.InputEvents || tr.OutputEvents != tr.InputEvents {
		t.Errorf("warmup=%d active=%d recovered=%d, unexpected delay stats: %+v", warmup, active, recovered, tr)
	}
}

func (p *scheduleProxyTest) expectReordered(t *testing.T, conn *ws.Conn, want ...string) {
	t.Helper()
	got := p.receive(t, conn, len(want))
	slices.Sort(got)
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Fatalf("flushed messages = %v, want %v", got, want)
	}
}

func checkIdleReorderStats(t *testing.T, stats engine.Stats, allowed, skipped, processed uint64) {
	t.Helper()
	total := allowed + skipped
	checkScheduledStats(t, stats, total, total, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != allowed || tr.ScheduleSkippedEvents != skipped {
		t.Errorf("want expired schedule with %d allowed and %d skipped, got %+v", allowed, skipped, tr)
	}
	if tr.InputEvents != processed || tr.OutputEvents != processed ||
		tr.BufferedEvents != 0 || tr.FlushErrors != 0 {
		t.Errorf("want %d reorder inputs and outputs, empty buffer and no flush errors, got %+v", processed, tr)
	}
}

const idleReorderDirection = `
  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 100
        schedule:
          duration: 500ms
`

func TestScheduleProxyReorderIdleFlush(t *testing.T) {
	p := startScheduleProxy(t, idleReorderDirection)
	p.send(t, p.upstream, "A", "B", "C")
	// Keep the source idle and the connection open until the schedule drains the buffer.
	p.expectReordered(t, p.client, "A", "B", "C")

	result := p.stop(t)
	checkIdleReorderStats(t, result.ProxyStats.UpstreamToDownstream.Stats, 3, 0, 3)
}

func TestScheduleProxyReorderIdleRecovery(t *testing.T) {
	p := startScheduleProxy(t, idleReorderDirection)
	p.send(t, p.upstream, "A", "B", "C")
	p.expectReordered(t, p.client, "A", "B", "C")

	p.send(t, p.upstream, "D", "E", "F")
	p.expect(t, p.client, "D", "E", "F")

	result := p.stop(t)
	checkIdleReorderStats(t, result.ProxyStats.UpstreamToDownstream.Stats, 3, 3, 3)
}

func TestScheduleProxyConditionalIdleFlush(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 100
        schedule:
          start_after_events: 1
          duration: 500ms`+notificationWhen)

	p.send(t, p.upstream, subscribeAckMessage)
	p.expect(t, p.client, subscribeAckMessage)

	n1, n2 := notificationMessage(1), notificationMessage(2)
	p.send(t, p.upstream, n1, pongMessage, n2)
	p.expect(t, p.client, pongMessage)
	p.expectReordered(t, p.client, n1, n2)

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	checkIdleReorderStats(t, stats, 3, 1, 2)
	tr := stats.Transformers[0]
	if !tr.Conditional || tr.MatchedEvents != 2 || tr.SkippedEvents != 1 {
		t.Errorf("unexpected notification matcher stats: %+v", tr)
	}
}

func TestScheduleProxyIdleFlushEventStart(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: reorder
        window: 100
        schedule:
          start_after_events: 2
          duration: 300ms
`)
	p.send(t, p.client, "A", "B")
	p.expect(t, p.upstream, "A", "B")

	p.send(t, p.client, "C")
	p.expect(t, p.upstream, "C")

	p.send(t, p.client, "D")
	p.expect(t, p.upstream, "D")

	result := p.stop(t)
	checkIdleReorderStats(t, result.ProxyStats.DownstreamToUpstream.Stats, 1, 3, 1)
}

func TestScheduleProxyIdleFlushBeforeReorderTimeout(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 100
        flush_timeout: 1h
        schedule:
          start_after_events: 1
          duration: 300ms
`)
	p.send(t, p.upstream, "READY")
	p.expect(t, p.client, "READY")

	p.send(t, p.upstream, "A", "B")
	p.expectReordered(t, p.client, "A", "B")

	result := p.stop(t)
	checkIdleReorderStats(t, result.ProxyStats.UpstreamToDownstream.Stats, 2, 1, 2)
}

func TestScheduleProxyBidirectionalIdleFlush(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: reorder
        window: 100
        schedule:
          start_after_events: 1
          duration: 300ms

  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 100
        schedule:
          start_after_events: 1
          duration: 600ms
`)
	p.send(t, p.client, "CLIENT_READY")
	p.expect(t, p.upstream, "CLIENT_READY")
	p.send(t, p.upstream, "SERVER_READY")
	p.expect(t, p.client, "SERVER_READY")

	p.send(t, p.client, "A", "B")
	p.send(t, p.upstream, "X", "Y")
	p.expectReordered(t, p.upstream, "A", "B")
	p.expectReordered(t, p.client, "X", "Y")

	p.send(t, p.client, "C")
	p.expect(t, p.upstream, "C")
	p.send(t, p.upstream, "Z")
	p.expect(t, p.client, "Z")

	result := p.stop(t)
	checkIdleReorderStats(t, result.ProxyStats.DownstreamToUpstream.Stats, 2, 2, 2)
	checkIdleReorderStats(t, result.ProxyStats.UpstreamToDownstream.Stats, 2, 2, 2)
}

func TestScheduleProxyIndependentCounters(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 2

  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 2
`)
	p.send(t, p.client, "A", "B")
	p.expect(t, p.upstream, "A", "B")
	p.send(t, p.upstream, "1")
	p.expect(t, p.client, "1")

	p.send(t, p.client, "C")
	p.expect(t, p.upstream, "C", "C")
	p.send(t, p.upstream, "2")
	p.expect(t, p.client, "2")

	p.send(t, p.client, "D", "E")
	p.expect(t, p.upstream, "D", "D", "E")
	p.send(t, p.upstream, "3")
	p.expect(t, p.client, "3", "3")

	result := p.stop(t)
	forward := result.ProxyStats.DownstreamToUpstream.Stats
	reverse := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, forward, 5, 7, 1)
	checkScheduledStats(t, reverse, 3, 4, 1)
	up := forward.Transformers[0]
	if !up.Scheduled || up.ScheduleState != "expired" ||
		up.ScheduleAllowedEvents != 2 || up.ScheduleSkippedEvents != 3 || up.AddedEvents != 2 {
		t.Errorf("unexpected forward stats: %+v", up)
	}
	down := reverse.Transformers[0]
	if !down.Scheduled || down.ScheduleState != "active" ||
		down.ScheduleAllowedEvents != 1 || down.ScheduleSkippedEvents != 2 || down.AddedEvents != 1 {
		t.Errorf("unexpected reverse stats: %+v", down)
	}
}

func TestScheduleProxyMultipleTransforms(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          max_events: 2

      - type: drop
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 2
`)
	p.send(t, p.upstream, "A", "B", "C", "D", "E")
	p.expect(t, p.client, "A", "A", "C", "D", "E")

	result := p.stop(t)
	stats := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 5, 5, 2)
	duplicate, drop := stats.Transformers[0], stats.Transformers[1]
	if !duplicate.Scheduled || duplicate.ScheduleState != "expired" ||
		duplicate.ScheduleAllowedEvents != 2 || duplicate.ScheduleSkippedEvents != 3 ||
		duplicate.InputEvents != 2 || duplicate.OutputEvents != 4 ||
		duplicate.AddedEvents != 2 || duplicate.RemovedEvents != 0 {
		t.Errorf("unexpected duplicate stats: %+v", duplicate)
	}
	if !drop.Scheduled || drop.ScheduleState != "expired" ||
		drop.ScheduleAllowedEvents != 2 || drop.ScheduleSkippedEvents != 5 ||
		drop.InputEvents != 2 || drop.OutputEvents != 0 ||
		drop.AddedEvents != 0 || drop.RemovedEvents != 2 {
		t.Errorf("unexpected drop stats: %+v", drop)
	}
}

func TestScheduleProxyPendingAtShutdown(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1
        schedule:
          start_after_events: 100
          max_events: 50
`)
	p.send(t, p.upstream, "A", "B", "C")
	p.expect(t, p.client, "A", "B", "C")

	result := p.stop(t)
	stats := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 3, 3, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "pending" ||
		tr.ScheduleAllowedEvents != 0 || tr.ScheduleSkippedEvents != 3 ||
		tr.InputEvents != 0 || tr.OutputEvents != 0 || tr.RemovedEvents != 0 {
		t.Errorf("unexpected pending drop stats: %+v", tr)
	}
}

const (
	authMessage         = `{"type":"auth"}`
	authAckMessage      = `{"type":"auth_ack"}`
	subscribeMessage    = `{"type":"subscribe"}`
	subscribeAckMessage = `{"type":"subscribe_ack"}`
	pingMessage         = `{"type":"ping"}`
	pongMessage         = `{"type":"pong"}`
	endMessage          = `{"type":"end"}`
)

func notificationMessage(id int) string {
	return fmt.Sprintf(`{"type":"notification","id":%d}`, id)
}

const notificationWhen = `
        when:
          type: payload
          matcher:
            type: json
            match:
              - path: $.type
                expected: notification
`

func TestScheduleProxyPreservesHandshake(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          start_after_events: 2
          max_events: 2`+notificationWhen)

	p.send(t, p.client, authMessage)
	p.expect(t, p.upstream, authMessage)
	p.send(t, p.upstream, authAckMessage)
	p.expect(t, p.client, authAckMessage)

	p.send(t, p.client, subscribeMessage)
	p.expect(t, p.upstream, subscribeMessage)
	p.send(t, p.upstream, subscribeAckMessage)
	p.expect(t, p.client, subscribeAckMessage)

	n1, n2, n3 := notificationMessage(1), notificationMessage(2), notificationMessage(3)
	p.send(t, p.upstream, n1, n2, n3, endMessage)
	p.expect(t, p.client, n1, n1, n2, n2, n3, endMessage)

	result := p.stop(t)
	checkScheduledStats(t, result.ProxyStats.DownstreamToUpstream.Stats, 2, 2, 0)
	reverse := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, reverse, 6, 8, 1)
	tr := reverse.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 2 || tr.ScheduleSkippedEvents != 4 ||
		!tr.Conditional || tr.MatchedEvents != 2 || tr.SkippedEvents != 0 ||
		tr.AddedEvents != 2 {
		t.Errorf("unexpected handshake and notification stats: %+v", tr)
	}
}

func TestScheduleProxyPreservesHeartbeat(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          max_events: 5`+notificationWhen)

	n1, n2, n3 := notificationMessage(1), notificationMessage(2), notificationMessage(3)
	p.send(t, p.upstream, n1, pongMessage, n2, pongMessage, n3, endMessage)
	p.expect(t, p.client, n1, n1, pongMessage, n2, n2, pongMessage, n3, n3, endMessage)

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 6, 9, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 5 || tr.ScheduleSkippedEvents != 1 ||
		!tr.Conditional || tr.MatchedEvents != 3 || tr.SkippedEvents != 2 ||
		tr.AddedEvents != 3 {
		t.Errorf("unexpected heartbeat and notification stats: %+v", tr)
	}
}

func TestScheduleProxyCountsUnmatchedMessages(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          max_events: 3`+notificationWhen)

	// Both acknowledgements count toward max_events even though neither matches.
	n1, n2 := notificationMessage(1), notificationMessage(2)
	p.send(t, p.upstream, authAckMessage, subscribeAckMessage, n1, n2, endMessage)
	p.expect(t, p.client, authAckMessage, subscribeAckMessage, n1, n1, n2, endMessage)

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 5, 6, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 3 || tr.ScheduleSkippedEvents != 2 ||
		!tr.Conditional || tr.MatchedEvents != 1 || tr.SkippedEvents != 2 ||
		tr.AddedEvents != 1 {
		t.Errorf("unexpected duplicate stats: %+v", tr)
	}
}

func TestScheduleProxyConditionalDrop(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1
        schedule:
          start_after_events: 1
          max_events: 4`+notificationWhen)

	n1, n2, n3 := notificationMessage(1), notificationMessage(2), notificationMessage(3)
	p.send(t, p.upstream, subscribeAckMessage, n1, pongMessage, n2, pongMessage, n3, endMessage)
	p.expect(t, p.client, subscribeAckMessage, pongMessage, pongMessage, n3, endMessage)

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 7, 5, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 4 || tr.ScheduleSkippedEvents != 3 ||
		!tr.Conditional || tr.MatchedEvents != 2 || tr.SkippedEvents != 2 ||
		tr.RemovedEvents != 2 {
		t.Errorf("unexpected drop stats: %+v", tr)
	}
}

func TestScheduleProxyConditionalReorder(t *testing.T) {
	p := startScheduleProxy(t, `
  upstream_to_downstream:
    transforms:
      - type: reorder
        window: 10
        schedule:
          max_events: 4`+notificationWhen)

	n1, n2, n3 := notificationMessage(1), notificationMessage(2), notificationMessage(3)
	p.send(t, p.upstream, n1, pongMessage)
	p.expect(t, p.client, pongMessage)

	// The unmatched acknowledgement expires the schedule and must follow the flushed buffer.
	p.send(t, p.upstream, n2, subscribeAckMessage)
	got := p.receive(t, p.client, 3)
	slices.Sort(got[:2])
	if want := []string{n1, n2, subscribeAckMessage}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	p.send(t, p.upstream, n3, endMessage)
	p.expect(t, p.client, n3, endMessage)

	stats := p.stop(t).ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, stats, 6, 6, 1)
	tr := stats.Transformers[0]
	if !tr.Scheduled || tr.ScheduleState != "expired" ||
		tr.ScheduleAllowedEvents != 4 || tr.ScheduleSkippedEvents != 2 ||
		!tr.Conditional || tr.MatchedEvents != 2 || tr.SkippedEvents != 2 ||
		tr.InputEvents != 2 || tr.OutputEvents != 2 || tr.BufferedEvents != 0 || tr.FlushErrors != 0 {
		t.Errorf("unexpected reorder stats: %+v", tr)
	}
}

func TestScheduleProxyBidirectionalMatching(t *testing.T) {
	p := startScheduleProxy(t, `
  downstream_to_upstream:
    transforms:
      - type: duplicate
        probability: 1
        schedule:
          max_events: 3
        when:
          type: payload
          matcher:
            type: json
            match:
              - path: $.type
                expected: subscribe

  upstream_to_downstream:
    transforms:
      - type: drop
        probability: 1
        schedule:
          max_events: 3`+notificationWhen)

	p.send(t, p.client, authMessage, subscribeMessage, pingMessage, subscribeMessage, endMessage)
	p.expect(t, p.upstream, authMessage, subscribeMessage, subscribeMessage, pingMessage, subscribeMessage, endMessage)

	n1, n2 := notificationMessage(1), notificationMessage(2)
	p.send(t, p.upstream, authAckMessage, n1, pongMessage, n2, endMessage)
	p.expect(t, p.client, authAckMessage, pongMessage, n2, endMessage)

	result := p.stop(t)
	forward := result.ProxyStats.DownstreamToUpstream.Stats
	reverse := result.ProxyStats.UpstreamToDownstream.Stats
	checkScheduledStats(t, forward, 5, 6, 1)
	checkScheduledStats(t, reverse, 5, 4, 1)
	duplicate, drop := forward.Transformers[0], reverse.Transformers[0]
	for _, tr := range []engine.TransformerStats{duplicate, drop} {
		if !tr.Scheduled || tr.ScheduleState != "expired" ||
			tr.ScheduleAllowedEvents != 3 || tr.ScheduleSkippedEvents != 2 ||
			!tr.Conditional || tr.MatchedEvents != 1 || tr.SkippedEvents != 2 {
			t.Errorf("unexpected schedule and matcher stats: %+v", tr)
		}
	}
	if duplicate.AddedEvents != 1 || duplicate.RemovedEvents != 0 {
		t.Errorf("unexpected forward duplicate stats: %+v", duplicate)
	}
	if drop.AddedEvents != 0 || drop.RemovedEvents != 1 {
		t.Errorf("unexpected reverse drop stats: %+v", drop)
	}
}
