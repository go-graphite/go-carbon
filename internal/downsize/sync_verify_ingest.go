package downsize

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const (
	verifyIngestHighBytes = 16 << 20
	verifyIngestLowBytes  = 4 << 20
	verifyIngestPoll      = 10 * time.Second
	tcpReceiveQueueMetric = "receiver_tcp_receive_queue_bytes"
	tcpSampleOKMetric     = "receiver_tcp_sample_success"
)

type verifyIngestOptions struct {
	enabled   bool
	high, low int64
}

// One guard follows the serial verify worker pools of a sync invocation.
// The feeder holds one permit per dispatched batch until its worker finishes.
type verifyIngestGuard struct {
	target    string
	high, low float64
	read      func(context.Context, *http.Client) (float64, error)

	mu                     sync.Mutex
	streams, limit, active int
	changed                chan struct{}
	unavailable            bool
	limitedAt              time.Time
	held                   time.Duration
}

func newVerifyIngestGuard(target string, port int, o verifyIngestOptions) *verifyIngestGuard {
	endpoint := targetMetricsURL(target, port, tcpReceiveQueueMetric, tcpSampleOKMetric)
	return &verifyIngestGuard{
		target: target, high: float64(o.high), low: float64(o.low),
		read: func(ctx context.Context, client *http.Client) (float64, error) {
			return readVerifyIngestQueue(ctx, client, endpoint)
		},
	}
}

func (g *verifyIngestGuard) start(ctx context.Context, streams int) func() {
	if g == nil {
		return func() {}
	}
	g.mu.Lock()
	if streams != g.streams {
		g.streams, g.limit = streams, streams
	}
	g.mu.Unlock()
	if streams <= 1 {
		return func() {}
	}
	stop := monitorTargetMetrics(ctx, verifyIngestPoll, func(ctx context.Context, client *http.Client) {
		queue, err := g.read(ctx, client)
		if ctx.Err() == nil {
			g.update(queue, err)
		}
	})
	return func() {
		stop()
		g.mu.Lock()
		defer g.mu.Unlock()
		g.endHold(time.Now())
	}
}

func (g *verifyIngestGuard) update(queue float64, err error) {
	g.mu.Lock()
	previous := g.limit
	next := previous
	reason := "queue_drained"
	switch {
	case err != nil:
		next, reason = g.streams, "metrics_unavailable"
	case queue >= g.high:
		next, reason = 1, "receive_queue_high"
	case queue <= g.low:
		// Restore at most a quarter of the pool on each healthy sample.
		step := (g.streams-1)/4 + 1
		next += min(g.streams-next, step)
	}
	availabilityChanged := g.unavailable != (err != nil)
	if availabilityChanged && err == nil && next == previous {
		reason = "metrics_available"
	}
	g.unavailable = err != nil
	g.setLimit(next, time.Now())
	g.mu.Unlock()
	if next != previous || availabilityChanged {
		fields := map[string]any{"target": g.target, "reason": reason, "streams": next, "previous_streams": previous}
		if err != nil {
			fields["level"], fields["error"] = "warn", err.Error()
		} else {
			fields["receive_queue_bytes"] = queue
		}
		event("sync_verify_ingest_guard", fields)
	}
}

// setLimit runs with mu held. Time is counted once per pool, even when
// several batches are in flight, and excludes time between verify rounds.
func (g *verifyIngestGuard) setLimit(limit int, now time.Time) {
	if limit < g.streams && g.limitedAt.IsZero() {
		g.limitedAt = now
	} else if limit == g.streams {
		g.endHold(now)
	}
	g.limit = limit
	g.signalCapacity()
}

func (g *verifyIngestGuard) endHold(now time.Time) {
	if !g.limitedAt.IsZero() {
		g.held += now.Sub(g.limitedAt)
		g.limitedAt = time.Time{}
	}
}

func (g *verifyIngestGuard) signalCapacity() {
	if g.changed != nil && g.active < g.limit {
		close(g.changed)
		g.changed = nil
	}
}

func (g *verifyIngestGuard) acquire(ctx context.Context) error {
	if g == nil {
		return ctx.Err()
	}
	for ctx.Err() == nil {
		g.mu.Lock()
		if g.active < g.limit {
			g.active++
			g.mu.Unlock()
			return nil
		}
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
	}
	return ctx.Err()
}

func (g *verifyIngestGuard) release() {
	if g != nil {
		g.mu.Lock()
		g.active--
		g.signalCapacity()
		g.mu.Unlock()
	}
}

func dispatchVerifyBatch[T any](ctx context.Context, g *verifyIngestGuard, jobs chan<- T, batch T) error {
	if err := g.acquire(ctx); err != nil {
		return err
	}
	select {
	case jobs <- batch:
		return nil
	case <-ctx.Done():
		g.release()
		return ctx.Err()
	}
}

func (g *verifyIngestGuard) heldSeconds() float64 {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	held := g.held
	if !g.limitedAt.IsZero() {
		held += time.Since(g.limitedAt)
	}
	return held.Seconds()
}

func readVerifyIngestQueue(ctx context.Context, client *http.Client, endpoint string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("TCP queue metrics HTTP %d", resp.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, err
	}
	samples := families[tcpSampleOKMetric].GetMetric()
	if len(samples) != 1 || samples[0].GetGauge().GetValue() != 1 {
		return 0, errors.New("TCP socket sample unavailable")
	}
	var queue float64
	seen := map[string]bool{}
	for _, metric := range families[tcpReceiveQueueMetric].GetMetric() {
		for _, label := range metric.GetLabel() {
			receiver := label.GetValue()
			if label.GetName() != "receiver" || (receiver != "tcp" && receiver != "pickle") {
				continue
			}
			gauge := metric.GetGauge()
			value := gauge.GetValue()
			if gauge == nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || seen[receiver] {
				return 0, fmt.Errorf("invalid TCP receive queue for %s", receiver)
			}
			seen[receiver] = true
			queue += value
		}
	}
	if len(seen) == 0 || math.IsInf(queue, 0) {
		return 0, errors.New("TCP receive queue metric unavailable")
	}
	return queue, nil
}
