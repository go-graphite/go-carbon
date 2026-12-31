package cache

import (
	"bytes"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

func TestWriteoutTryGetDoesNotRebuild(t *testing.T) {
	c := New()
	q := c.WriteoutQueue()
	c.Add(points.OnePoint("queued.metric", 1, 1790000000))
	if q.TryGet() != "" {
		t.Fatal("nonblocking read rebuilt the queue")
	}
	q.update()
	if got := q.TryGet(); got != "queued.metric" {
		t.Fatalf("queued name %q", got)
	}
	if q.TryGet() != "" {
		t.Fatal("drained queue returned work")
	}
	if _, ok := c.PopNotConfirmed("queued.metric"); !ok {
		t.Fatal("queue read popped the points")
	}
}

func TestWriteoutDebugStatePreservesDequeue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		capture bool
		planned int
		kept    int
	}{
		{name: "ordinary", planned: 1},
		{name: "retained capture", capture: true, planned: 2, kept: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(observe bool) []byte {
				t.Helper()
				c := New()
				defer c.Stop()
				ordinary := points.OnePoint("thin.metric", math.Copysign(0, -1), 1)
				var stream RecoveryStream
				source := stream.NextCaptured()
				var want []*points.Points
				if tc.capture {
					c.SetCaptureDrain(true)
					rich := &points.Points{Metric: "rich.metric"}
					for i := range restartRichMinPoints {
						rich.Add(math.Float64frombits(0x7ff8000000000001+uint64(i)), int64(i))
					}
					c.AddRecoveredFrom(rich, source)
					want = append(want, rich)
				}
				c.Add(ordinary)
				want = append(want, ordinary)
				q := c.WriteoutQueue()
				q.update()
				if tc.capture {
					q.update()
				}
				q.notifyAt(q.epoch.Add(41 * time.Nanosecond))
				if observe {
					state := fmt.Sprintf("planned=%d retained=%d refresh=%s wake=42", tc.planned, tc.kept, q.refreshAt)
					if got := q.DebugState(); got != state {
						t.Fatalf("queue state = %q, want %q", got, state)
					}
				}

				var transcript []byte
				for _, expected := range want {
					name := q.TryGet()
					batch, ok := c.PopNotConfirmed(name)
					if !ok || !bytes.Equal(batch.AppendBinary(nil), expected.AppendBinary(nil)) {
						t.Fatalf("dequeued %q, want exact batch for %q", name, expected.Metric)
					}
					transcript = batch.AppendBinary(transcript)
					c.Confirm(batch)
				}
				if got := q.TryGet(); got != "" || !c.IsEmpty() || source.Pending() != 0 {
					t.Fatalf("drain left work: next=%q pending=%d", got, source.Pending())
				}
				return transcript
			}
			if control, observed := run(false), run(true); !bytes.Equal(control, observed) {
				t.Fatal("diagnostics changed the ordered writeout bytes")
			}
		})
	}
}
