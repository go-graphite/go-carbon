package downsize

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// pipedFakeSync overlaps copy waves like the live backend: it reports a
// pipeline depth, lets Copy calls run concurrently and can cancel the run in
// the middle of a wave, as SIGTERM does.
type pipedFakeSync struct {
	*fakeSync
	active, peak, calls atomic.Int64
	cancelAt            int64
	cancel              context.CancelFunc
	overlap             chan struct{}
	overlapOnce         sync.Once
}

func (p *pipedFakeSync) copyPipelineDepth(string) int { return 4 }

func (p *pipedFakeSync) Copy(ctx context.Context, source, target string, names []string, journal string) (syncCopyResult, error) {
	n := p.active.Add(1)
	defer p.active.Add(-1)
	for peak := p.peak.Load(); n > peak && !p.peak.CompareAndSwap(peak, n); peak = p.peak.Load() {
	}
	// The first wave waits for a second wave to enter, regardless of how
	// long journal writes take.
	if n >= 2 {
		p.overlapOnce.Do(func() { close(p.overlap) })
	}
	select {
	case <-p.overlap:
	case <-ctx.Done():
		return syncCopyResult{}, ctx.Err()
	}
	if p.calls.Add(1) == p.cancelAt && p.cancel != nil {
		p.cancel()
	}
	if ctx.Err() != nil {
		return syncCopyResult{}, ctx.Err() // an aborted wave leaves no receipt
	}
	return p.fakeSync.Copy(ctx, source, target, names, journal)
}

func pipedSyncFixture(t *testing.T, names int) (*pipedFakeSync, syncOptions, []string) {
	t.Helper()
	f := newFakeSync()
	var missing []string
	for i := range names {
		n := fmt.Sprintf("m.%03d", i)
		putPipedSeries(f, syncD1, n)
		missing = append(missing, n)
	}
	putPipedSeries(f, syncD1, "a.clean")
	putPipedSeries(f, syncT, "a.clean")
	o := syncOptions{to: syncT, from: []string{syncD1}, state: unsyncedStateDir(t), streams: 2, batch: 2, maxRounds: 4,
		now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	return &pipedFakeSync{fakeSync: f, overlap: make(chan struct{})}, o, missing
}

func putPipedSeries(f *fakeSync, host, name string) {
	s := f.store(host)
	s.archives[name] = syncTestSchema
	s.points[name] = map[int64]map[int64]float64{}
	for _, a := range syncTestSchema {
		_, until := syncWindow(syncTestNow, a, 0)
		s.points[name][a.Step] = map[int64]float64{until - a.Step: 42}
	}
}

// spec: A sync copy of 17 missing names overlaps at least 2 and at most 4 waves.
func TestPerfSyncCopyWavesOverlap(t *testing.T) {
	t.Parallel()
	p, o, missing := pipedSyncFixture(t, 17) // four full waves and a tail
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := runSync(ctx, o, p); err != nil {
		t.Fatal(err)
	}
	if p.peak.Load() < 2 {
		t.Fatalf("copy waves did not overlap: peak %d", p.peak.Load())
	}
	if p.peak.Load() > 4 {
		t.Fatalf("more waves in flight than the pipeline depth: %d", p.peak.Load())
	}
	dst := p.store(syncT)
	seen := map[string]int{}
	for _, c := range p.copies {
		_, list, _ := strings.Cut(c, " ")
		for _, n := range strings.Split(list, ",") {
			seen[n]++
		}
	}
	for _, n := range missing {
		if _, ok := dst.archives[n]; !ok {
			t.Fatalf("%s not copied", n)
		}
		if seen[n] != 1 {
			t.Fatalf("%s copied %d times", n, seen[n])
		}
	}
}

// SIGTERM in the middle of overlapping waves: the resumed run never repeats a
// wave that has a receipt and copies every name the first run did not finish.
func TestSyncCopyWavesResumeAfterCancel(t *testing.T) {
	t.Parallel()
	p, o, missing := pipedSyncFixture(t, 25) // six full waves and a tail beyond the cut
	resumeCtx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(resumeCtx)
	defer cancel()
	p.cancel, p.cancelAt = cancel, 6
	if err := runSync(ctx, o, p); err == nil {
		t.Fatal("interrupted run must fail")
	}
	first := map[string]bool{}
	for _, c := range p.copies {
		_, list, _ := strings.Cut(c, " ")
		for _, n := range strings.Split(list, ",") {
			first[n] = true
		}
	}
	if len(first) == 0 || len(first) >= len(missing) {
		t.Fatalf("the interruption should fall inside the copy phase, copied %d of %d", len(first), len(missing))
	}
	before := len(p.copies)
	p.cancel, p.cancelAt = nil, 0
	if err := runSync(resumeCtx, o, p); err != nil {
		t.Fatal(err)
	}
	for _, c := range p.copies[before:] {
		_, list, _ := strings.Cut(c, " ")
		for _, n := range strings.Split(list, ",") {
			if first[n] {
				t.Fatalf("resume recopied %s (copy %q)", n, c)
			}
		}
	}
	dst := p.store(syncT)
	for _, n := range missing {
		if _, ok := dst.archives[n]; !ok {
			t.Fatalf("%s not copied after resume", n)
		}
	}
}
