package v2index

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestPublishSortedMatchesPublish streams unaligned spans (some empty) and
// gets newRun's exact bytes, block offsets and positions, so the iterator,
// seeks and removed-name positions keep their meaning.
func TestPublishSortedMatchesPublish(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var names []string
	for i := range 5000 {
		names = append(names, fmt.Sprintf("app%02d.host%03d.m%d", rng.IntN(7), rng.IntN(300), i))
	}
	slices.Sort(names)
	names = slices.Compact(names)
	for _, cuts := range [][]int{{}, {1}, {31, 32, 33}, {100, 100, 101, 4999}, {0, 7, 2500, len(names)}} {
		bounds := append(append([]int{0}, cuts...), len(names))
		var c Catalog
		if err := c.PublishSorted(1, len(bounds)-1, func(i int, add func([]byte)) {
			for _, n := range names[bounds[i]:bounds[i+1]] {
				add([]byte(n))
			}
		}); err != nil {
			t.Fatal(cuts, err)
		}
		got, want := c.Snapshot().levels[0].run, newRun(names)
		if !bytes.Equal(got.data, want.data) || !slices.Equal(got.blocks, want.blocks) || got.n != want.n || c.Snapshot().Len() != len(names) {
			t.Fatalf("cuts %v: run differs from newRun", cuts)
		}
		if !c.Snapshot().EqualNames(names) {
			t.Fatalf("cuts %v: names differ", cuts)
		}
	}
	var c Catalog
	if err := c.PublishSorted(1, 2, func(i int, add func([]byte)) { add([]byte(names[1-i])) }); err == nil {
		t.Fatal("unsorted spans published")
	}
	if err := c.PublishSorted(2, 1, func(_ int, add func([]byte)) { add([]byte("a..b")) }); err == nil {
		t.Fatal("name without a classic path published")
	}
	calls := 0
	if err := c.PublishSorted(3, 1, func(_ int, add func([]byte)) {
		calls++
		for _, n := range names[:calls*40] {
			add([]byte(n))
		}
	}); err == nil {
		t.Fatal("a listing that changed between passes published")
	}
}
