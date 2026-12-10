package downsize

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/restartcpu"
)

// Batched replay must rebuild exactly the union that row-by-row redoMerge
// builds, including overlapping, adjacent, duplicate and unordered ranges.
func TestRedoGuardReplayMatchesIncrementalMerge(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	var rows []syncRow
	want := map[uint64][]syncRedoRange{}
	for range 3000 {
		var w syncRedoWork
		for range 1 + rng.IntN(3) {
			w.Keys = append(w.Keys, uint64(rng.IntN(4)))
		}
		for range 1 + rng.IntN(40) {
			first := rng.Int64N(redoReplayBatch / 2)
			w.IDs = append(w.IDs, syncRedoRange{first, first + rng.Int64N(3)})
		}
		for _, k := range w.Keys {
			for _, r := range w.IDs {
				want[k] = redoMerge(want[k], r)
			}
		}
		rows = append(rows, syncRow{Kind: "verified", Work: []syncRedoWork{w}})
	}
	g := newSyncRedoGuard(&syncJournal{rows: rows})
	if !reflect.DeepEqual(g.seen.snapshot(), want) {
		t.Fatal("batched replay differs from incremental merge")
	}
}

// A journal of many disjoint ranges replayed newest-first was quadratic.
func TestRedoGuardReplayManyDisjointRanges(t *testing.T) {
	// Run serially so the process CPU clock measures this test's work.
	// The replay guard should catch quadratic work even on a busy machine.
	const rangesPerRow = 128
	// Cross both merge thresholds, then leave one row for the final sweep.
	const n = 3*redoReplayBatch + rangesPerRow
	ids := make([]syncRedoRange, n)
	for i := range ids {
		id := int64(2 * (n - 1 - i))
		ids[i] = syncRedoRange{id, id}
	}
	keys := []uint64{7}
	rows := make([]syncRow, 0, n/rangesPerRow)
	for batch := range slices.Chunk(ids, rangesPerRow) {
		rows = append(rows, syncRow{Kind: "verified", Work: []syncRedoWork{{Keys: keys, IDs: batch}}})
	}
	started := restartcpu.CPU()
	g := newSyncRedoGuard(&syncJournal{rows: rows})
	var count int
	for _, block := range g.seen.blocks {
		count += len(block[7])
	}
	if count != n || !g.seen.contains(7, 0) || !g.seen.contains(7, 2*(n-1)) {
		t.Fatal("unexpected union", count)
	}
	cpu := restartcpu.CPU() - started
	if cpu > 5 {
		t.Fatalf("replay of %d disjoint ranges used %.3fs CPU", n, cpu)
	}
	t.Logf("replay of %d disjoint ranges used %.3fs CPU", n, cpu)
}
