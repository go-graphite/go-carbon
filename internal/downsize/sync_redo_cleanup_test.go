package downsize

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"sort"
	"sync"
	"testing"
)

// Frozen pre-optimization implementation: keep independent of the fast path.
func referenceRedoWithout(r []syncRedoRange, ids []int64) []syncRedoRange {
	out := append([]syncRedoRange(nil), r...)
	for _, id := range ids {
		at := sort.Search(len(out), func(i int) bool { return out[i].Last >= id })
		if at == len(out) || out[at].First > id {
			continue
		}
		hit := out[at]
		switch {
		case hit.First == id && hit.Last == id:
			out = append(out[:at], out[at+1:]...)
		case hit.First == id:
			out[at].First++
		case hit.Last == id:
			out[at].Last--
		default:
			out[at].Last = id - 1
			out = append(out, syncRedoRange{})
			copy(out[at+2:], out[at+1:])
			out[at+1] = syncRedoRange{id + 1, hit.Last}
		}
	}
	return out
}

// Unresolved names are pending, so their reads cannot become clean receipts.
func referenceRedoCleanWork(seen map[uint64][]syncRedoRange, ctx context.Context, row syncRow) []syncRedoWork {
	b, ok := ctx.Value(syncRedoContextKey{}).(*syncRedoBatch)
	if !ok {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var dirty []int64
	add := func(n string) {
		if id, ok := b.ids[n]; ok {
			dirty = append(dirty, id)
		}
	}
	for _, h := range row.Holes {
		add(h.Name)
	}
	for _, n := range row.Unindexed {
		add(n)
	}
	for _, n := range row.Short {
		add(n)
	}
	for _, x := range row.Skipped {
		add(x.Name)
	}
	for _, x := range row.Resolved {
		add(x.Name)
	}
	for k, r := range seen {
		seen[k] = referenceRedoWithout(r, dirty)
	}
	var work []syncRedoWork
	for _, w := range b.work {
		w.IDs = referenceRedoWithout(w.IDs, dirty)
		if len(w.IDs) > 0 {
			merged := false
			for i := range work {
				if work[i].Reason == w.Reason && reflect.DeepEqual(work[i].IDs, w.IDs) {
					work[i].Keys = append(work[i].Keys, w.Keys...)
					merged = true
					break
				}
			}
			if !merged {
				work = append(work, w)
			}
		}
	}
	for i := range work {
		sort.Slice(work[i].Keys, func(a, b int) bool { return work[i].Keys[a] < work[i].Keys[b] })
	}
	sort.Slice(work, func(a, b int) bool {
		x, y := work[a], work[b]
		if x.Reason != y.Reason {
			return x.Reason < y.Reason
		}
		for i := 0; i < min(len(x.IDs), len(y.IDs)); i++ {
			if x.IDs[i].First != y.IDs[i].First {
				return x.IDs[i].First < y.IDs[i].First
			}
			if x.IDs[i].Last != y.IDs[i].Last {
				return x.IDs[i].Last < y.IDs[i].Last
			}
		}
		if len(x.IDs) != len(y.IDs) {
			return len(x.IDs) < len(y.IDs)
		}
		for i := 0; i < min(len(x.Keys), len(y.Keys)); i++ {
			if x.Keys[i] != y.Keys[i] {
				return x.Keys[i] < y.Keys[i]
			}
		}
		return len(x.Keys) < len(y.Keys)
	})
	return work
}

func cloneCleanupBatch(ctx context.Context) context.Context {
	b := ctx.Value(syncRedoContextKey{}).(*syncRedoBatch)
	copyBatch := &syncRedoBatch{ids: b.ids, reasons: b.reasons}
	for _, w := range b.work {
		copyBatch.work = append(copyBatch.work, syncRedoWork{
			Keys: append([]uint64(nil), w.Keys...), IDs: append([]syncRedoRange(nil), w.IDs...), Reason: w.Reason,
		})
	}
	return context.WithValue(context.Background(), syncRedoContextKey{}, copyBatch)
}

// Compare the ordinal index with a flat, normalized view of the old history.
func (h *syncRedoHistory) snapshot() map[uint64][]syncRedoRange {
	out := make(map[uint64][]syncRedoRange)
	for k, ranges := range h.wide {
		out[k] = append(out[k], ranges...)
	}
	for _, block := range h.blocks {
		for k, ranges := range block {
			out[k] = append(out[k], ranges...)
		}
	}
	for k, ranges := range out {
		out[k] = redoNormalize(ranges)
	}
	return out
}

func compareCleanupState(t *testing.T, history *syncRedoHistory, want map[uint64][]syncRedoRange) {
	t.Helper()
	for k, r := range want {
		if len(r) == 0 {
			delete(want, k)
		}
	}
	if got := history.snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("guard state differs: got %v, want %v", got, want)
	}
}

func TestRedoCleanupDifferential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(17, 29))
	fast := newSyncRedoGuard(&syncJournal{})
	old := make(map[uint64][]syncRedoRange)
	var fastRows, oldRows []syncRow
	const cases = 2000
	for step := range cases {
		ctx := redoBatchContext(context.Background(), nil, nil)
		b := ctx.Value(syncRedoContextKey{}).(*syncRedoBatch)
		// Repeated scopes and overlapping ranges grow state across batches, so
		// invalidations must also reach scopes absent from the current batch.
		for range 1 + rng.IntN(5) {
			first := redoBlockSize - 64 + rng.Int64N(128)
			w := syncRedoWork{Keys: []uint64{uint64(rng.IntN(64))},
				IDs: []syncRedoRange{{first, first + rng.Int64N(16)}}, Reason: []string{"", "changed"}[rng.IntN(2)]}
			fast.remember(w)
			key := w.Keys[0]
			old[key] = redoMerge(old[key], w.IDs[0])
			b.work = append(b.work, w)
		}
		var row syncRow
		if step%3 != 0 { // One third of batches are entirely clean.
			for n := range 1 + rng.IntN(10) {
				name := fmt.Sprintf("name-%d", n)
				b.ids[name] = redoBlockSize - 64 + rng.Int64N(160)
				switch rng.IntN(5) {
				case 0:
					row.Holes = append(row.Holes, syncHole{Name: name})
				case 1:
					row.Unindexed = append(row.Unindexed, name)
				case 2:
					row.Short = append(row.Short, name)
				case 3:
					row.Skipped = append(row.Skipped, syncSkip{Name: name})
				case 4:
					row.Resolved = append(row.Resolved, syncSkip{Name: name})
				}
			}
		}
		// Unknown names must not invalidate catalog ID zero.
		row.Unindexed = append(row.Unindexed, "unknown")
		got := fast.cleanWork(cloneCleanupBatch(ctx), row)
		want := referenceRedoCleanWork(old, cloneCleanupBatch(ctx), row)
		gotJSON, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		wantJSON, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotJSON) != string(wantJSON) {
			t.Fatalf("batch %d receipts differ: got %s, want %s", step, gotJSON, wantJSON)
		}
		if step%10 == 0 {
			compareCleanupState(t, &fast.seen, old)
		}
		fastRows = append(fastRows, syncRow{Kind: "verified", Work: got})
		oldRows = append(oldRows, syncRow{Kind: "verified", Work: want})
		if step%25 == 24 {
			// JSON round-trip the real journal rows before replay, then continue
			// invalidating and accumulating work on the resumed guards.
			data, err := json.Marshal(fastRows)
			if err != nil {
				t.Fatal(err)
			}
			var replayed []syncRow
			if err := json.Unmarshal(data, &replayed); err != nil {
				t.Fatal(err)
			}
			fast = newSyncRedoGuard(&syncJournal{rows: replayed})
			clear(old)
			for _, row := range oldRows {
				for _, w := range row.Work {
					for _, k := range w.Keys {
						old[k] = append(old[k], w.IDs...)
					}
				}
			}
			for k, ranges := range old {
				old[k] = redoNormalize(ranges)
			}
			compareCleanupState(t, &fast.seen, old)
			// Keep the randomized replay fixture bounded without losing state.
			fastRows, oldRows = nil, nil
			for k, r := range fast.seen.snapshot() {
				w := syncRedoWork{Keys: []uint64{k}, IDs: append([]syncRedoRange(nil), r...)}
				fastRows = append(fastRows, syncRow{Kind: "verified", Work: []syncRedoWork{w}})
				oldRows = append(oldRows, syncRow{Kind: "verified", Work: []syncRedoWork{w}})
			}
		}
	}
	t.Logf("%d randomized batches identical, including 80 journal resumes", cases)
}

func TestRedoWithoutCopyOnWrite(t *testing.T) {
	t.Parallel()
	ranges := []syncRedoRange{{0, 3}, {6, 9}, {math.MaxInt64 - 1, math.MaxInt64}}
	for _, ids := range [][]int64{nil, {4, 5, 10}, {0}, {1, 1, 2, 6, 8}, {math.MaxInt64}, {0, 1, 2, 3, 6, 7, 8, 9, math.MaxInt64 - 1, math.MaxInt64}} {
		original := append([]syncRedoRange(nil), ranges...)
		got, want := redoWithout(ranges, ids), referenceRedoWithout(ranges, ids)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("IDs %v: got %v want %v", ids, got, want)
		}
		if !reflect.DeepEqual(ranges, original) {
			t.Fatal("subtraction mutated input")
		}
		changed := !reflect.DeepEqual(got, ranges)
		if len(got) > 0 && (&got[0] == &ranges[0]) == changed {
			t.Fatal("incorrect copy-on-write ownership")
		}
	}
}

func TestRedoCleanupInvalidatesOlderScopes(t *testing.T) {
	t.Parallel()
	g := newSyncRedoGuard(&syncJournal{})
	g.remember(syncRedoWork{Keys: []uint64{1, 2}, IDs: []syncRedoRange{{0, 2}}})
	g.remember(syncRedoWork{Keys: []uint64{3}, IDs: []syncRedoRange{{1, 1}}})
	ctx := redoBatchContext(context.Background(), []string{"dirty"}, []int64{1})
	ctx.Value(syncRedoContextKey{}).(*syncRedoBatch).work = []syncRedoWork{{Keys: []uint64{4}, IDs: []syncRedoRange{{1, 1}}}}
	if work := g.cleanWork(ctx, syncRow{Short: []string{"dirty"}}); len(work) != 0 {
		t.Fatal("dirty receipt survived", work)
	}
	want := map[uint64][]syncRedoRange{1: {{0, 0}, {2, 2}}, 2: {{0, 0}, {2, 2}}}
	compareCleanupState(t, &g.seen, want)
}

func TestRedoCleanupConcurrentBackendCompletion(t *testing.T) {
	t.Parallel()
	g := newSyncRedoGuard(&syncJournal{})
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for batch := range 100 {
				id := int64(worker*100 + batch)
				ctx := redoBatchContext(context.Background(), []string{"name"}, []int64{id})
				finish, err := g.begin(ctx, "verify", "store", []string{"name"}, 0, 100)
				if err != nil {
					t.Error(err)
					return
				}
				finish(true)
				row := syncRow{}
				if batch%2 == 0 {
					row.Short = []string{"name"}
				}
				g.cleanWork(ctx, row)
			}
		})
	}
	wg.Wait()
	k := redoKey("verify", "store", 0, 100)
	for id := int64(0); id < 800; id++ {
		if got := g.seen.contains(k, id); got != (id%2 == 1) {
			t.Fatalf("ID %d retained=%v", id, got)
		}
	}
}

// Benchmark the complete per-batch cleanup with growing historical state. A
// dirty hit affects one old scope, restored before the next iteration; all
// other scopes remain unchanged. Setup is excluded from ns/op and allocations.
func BenchmarkRedoCleanup(b *testing.B) {
	for _, size := range []int{1000, 100000, 1000000} {
		for _, mode := range []string{"clean", "dirty-miss", "dirty-hit"} {
			for _, impl := range []string{"old", "new"} {
				b.Run(fmt.Sprintf("seen=%d/%s/%s", size, mode, impl), func(b *testing.B) {
					g := newSyncRedoGuard(&syncJournal{})
					old := make(map[uint64][]syncRedoRange)
					for k := range size {
						span := syncRedoRange{int64(k) * 128, int64(k)*128 + 99}
						if impl == "old" {
							old[uint64(k)] = []syncRedoRange{span}
						} else {
							g.seen.add(uint64(k), span)
						}
					}
					original := syncRedoRange{0, 99}
					id := int64(50)
					if mode == "dirty-miss" {
						id = int64(size)*128 + 1
					}
					ctx := redoBatchContext(context.Background(), []string{"name"}, []int64{id})
					ctx.Value(syncRedoContextKey{}).(*syncRedoBatch).work = []syncRedoWork{{Keys: []uint64{0}, IDs: []syncRedoRange{{0, 99}}}}
					row := syncRow{}
					if mode != "clean" {
						row.Short = []string{"name"}
					}

					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if impl == "old" {
							old[0] = []syncRedoRange{original}
							referenceRedoCleanWork(old, ctx, row)
						} else {
							g.seen.add(0, original)
							g.cleanWork(ctx, row)
						}
					}
				})
			}
		}
	}
}

func TestRedoCleanupWideJournalRange(t *testing.T) {
	t.Parallel()
	work := syncRedoWork{Keys: []uint64{1}, IDs: []syncRedoRange{{0, math.MaxInt64}}}
	g := newSyncRedoGuard(&syncJournal{rows: []syncRow{{Work: []syncRedoWork{work}}}})
	g.seen.add(1, syncRedoRange{redoBlockSize - 1, redoBlockSize + 1})
	dirty := []int64{0, redoBlockSize - 1, redoBlockSize, math.MaxInt64}
	g.seen.invalidate(dirty)
	for _, id := range dirty {
		if g.seen.contains(1, id) {
			t.Fatalf("dirty ordinal %d survived", id)
		}
	}
	compareCleanupState(t, &g.seen, map[uint64][]syncRedoRange{
		1: {{1, redoBlockSize - 2}, {redoBlockSize + 1, math.MaxInt64 - 1}},
	})
}
