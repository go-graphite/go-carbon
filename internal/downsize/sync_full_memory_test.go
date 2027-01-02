package downsize

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
)

type boundedFullSync struct {
	*fakeSync
	largest       atomic.Int64
	digestLargest atomic.Int64
	digestCalls   atomic.Int64
}

func (b *boundedFullSync) Digest(ctx context.Context, source string, names []string, from, until int64) (map[string][]syncDigest, error) {
	b.digestCalls.Add(1)
	for old := b.digestLargest.Load(); int64(len(names)) > old; old = b.digestLargest.Load() {
		if b.digestLargest.CompareAndSwap(old, int64(len(names))) {
			break
		}
	}
	return b.fakeSync.Digest(ctx, source, names, from, until)
}

func (b *boundedFullSync) Fetch(ctx context.Context, source string, names []string, from, until int64) (map[string]syncSeries, error) {
	for old := b.largest.Load(); int64(len(names)) > old; old = b.largest.Load() {
		if b.largest.CompareAndSwap(old, int64(len(names))) {
			break
		}
	}
	return b.fakeSync.Fetch(ctx, source, names, from, until)
}

// spec: Full-history verification of 500 names requests exactly 4 digest batches for 4 stores despite a smaller point-read budget.
func TestPerfFullHistoryDigestBatch(t *testing.T) {
	t.Parallel()
	f := newFakeSync()
	// All stores disagree, so every name takes the materialized fallback.
	// Check the production budget against a 500-name week, then preserve its
	// split boundaries with a shorter archive for the materialized comparison.
	names := make([]string, 500)
	weekFrom, weekUntil := syncWindow(syncTestNow, syncArchive{Step: 60, Points: 7 * 1440}, 0)
	batch := fullVerifyBatchNames(len(names), 4, 60, weekFrom, weekUntil, defaultFullVerifyBudget)
	if batch < 1 || batch > 64 {
		t.Fatalf("week-long fallback allows %d names in one peer response; want 1–64", batch)
	}
	const points = 144
	schema := []syncArchive{{Step: 60, Points: points}}
	from, until := syncWindow(syncTestNow, schema[0], 0)
	schemas := make(map[string][]syncArchive)
	for i := range names {
		n := fmt.Sprintf("memory.%04d", i)
		names[i] = n
		schemas[n] = schema
		// Fetch still materializes every point in the archive. Seed sparse
		// finite anchors instead of retaining four additional dense map copies;
		// the missing middle point forces the same fallback for every name.
		for _, source := range []string{syncT, syncD1, syncD2, syncP} {
			st := f.store(source)
			st.archives[n] = schema
			st.points[n] = map[int64]map[int64]float64{60: {from: 1, syncTestNow - 3600: 42, until - 60: 2}}
		}
		delete(f.store(syncT).points[n][60], syncTestNow-3600)
	}
	o := syncOptions{to: syncT, from: []string{syncD1, syncD2, syncP}}
	b := &boundedFullSync{fakeSync: f}
	s := &syncer{o: o, b: b, fullVerifyBudget: int64(batch) * 4 * 8 * 4 * ((until-from)/60 + 2)}
	for _, n := range names {
		s.masks.Store(n, uint64(7))
	}
	var want, got syncRow
	if err := s.checkFullReference(context.Background(), &want, names, schemas); err != nil {
		t.Fatal(err)
	}
	b.largest.Store(0)
	if err := s.checkFull(context.Background(), &got, names, schemas, syncTestNow); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ordered hole verdict changed: got %d, want %d", len(got.Holes), len(want.Holes))
	}
	if calls := b.digestCalls.Load(); calls != 4 {
		t.Fatalf("got %d digest RPCs, want one per store (4)", calls)
	}
	if largest := b.digestLargest.Load(); largest != 500 {
		t.Fatalf("digest batch has %d names, want 500 independent of point budget", largest)
	}
	if largest := b.largest.Load(); largest != int64(batch) {
		t.Fatalf("fallback retained %d names in one peer response; want %d", largest, batch)
	}
}
