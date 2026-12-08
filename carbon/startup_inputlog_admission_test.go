//go:build unix

package carbon

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/points"
)

// countingAdmission counts frame/group reservations and refuses the first
// refuse calls; everything else is the cache's own admission.
type countingAdmission struct {
	*cache.Cache
	calls, refuse atomic.Int64
}

func (a *countingAdmission) HasRecoveryCapacityBatch(n int, cost int64) bool {
	a.calls.Add(1)
	if a.refuse.Add(-1) >= 0 {
		return false
	}
	return a.Cache.HasRecoveryCapacityBatch(n, cost)
}

func TestReplayInputSegmentReservesOncePerFrame(t *testing.T) {
	const frames, metrics = 3, 100
	var wire [][]byte
	for f := range frames {
		var raw []byte
		for j := range metrics {
			p := &points.Points{Metric: fmt.Sprintf("frame.reserve.%d", j)}
			for k := range 2 {
				p.Add(float64(f*10+k), 1700000000+int64(f*10+k))
			}
			raw = p.AppendBinary(raw)
		}
		wire = append(wire, raw)
	}
	segment := inputlogCaptureFixture(t, wire...)
	for _, refuse := range []int64{0, 1} {
		t.Run(fmt.Sprint("refuse", refuse), func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "capture")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write(segment); err != nil {
				t.Fatal(err)
			}
			core := cache.New()
			core.SetMaxSize(0)
			core.SetRecoveryMemory(func() (uint64, bool) { return 1 << 30, true })
			admission := &countingAdmission{Cache: core}
			admission.refuse.Store(refuse)
			var stream cache.RecoveryStream
			seg := &startupSegment{file: f, source: stream.Next()}
			seg.size.Store(int64(len(segment)))
			sink := &startupSink{admission: admission, add: core.AddRecoveredFrom, groupedAdd: core.AddRecoveryMetric}
			var advanced int64
			n, err := batchReplayOwner().replayInputSegment(seg, sink, 0, func(int64, int) { advanced++ })
			if err != nil || n != frames*metrics*2 {
				t.Fatal("replay", n, err)
			}
			// A refused frame falls back to one reservation per metric group.
			if want := advanced + refuse*metrics; admission.calls.Load() != want {
				t.Fatalf("%d reservations for %d frames, want %d", admission.calls.Load(), advanced, want)
			}
			for j := range metrics {
				got := core.Get(fmt.Sprintf("frame.reserve.%d", j))
				if len(got) != frames*2 {
					t.Fatalf("metric %d: %d points, want %d", j, len(got), frames*2)
				}
			}
		})
	}
}
