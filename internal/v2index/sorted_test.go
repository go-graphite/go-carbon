package v2index

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// TestPublishSortedMatchesPublish compares block bytes and name positions,
// including a partial final block and an empty catalog.
func TestPublishSortedMatchesPublish(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var names []string
	for i := range 5000 {
		names = append(names, fmt.Sprintf("app%02d.host%03d.m%d", rng.IntN(7), rng.IntN(300), i))
	}
	slices.Sort(names)
	names = slices.Compact(names)
	var c Catalog
	if err := c.PublishSorted(1, func(add func([]byte)) {
		for _, n := range names {
			add([]byte(n))
		}
	}); err != nil {
		t.Fatal(err)
	}
	got, want := c.Snapshot().levels[0].run, newRun(names)
	if !slices.EqualFunc(got.blocks, want.blocks, bytes.Equal) || got.n != want.n || !c.Snapshot().EqualNames(names) {
		t.Fatal("run differs from newRun")
	}
	if err := c.PublishSorted(2, func(func([]byte)) {}); err != nil || c.Snapshot().Len() != 0 {
		t.Fatalf("empty publication: %v", err)
	}
	if err := c.PublishSorted(3, func(add func([]byte)) {
		add([]byte(names[1]))
		add([]byte(names[0]))
	}); err == nil {
		t.Fatal("unsorted listing published")
	}
	if err := c.PublishSorted(3, func(add func([]byte)) { add([]byte("a..b")) }); err == nil {
		t.Fatal("name without a classic path published")
	}
	calls := 0
	if err := c.PublishSorted(3, func(add func([]byte)) {
		calls++
		for _, n := range names[:40] {
			add([]byte(n))
		}
	}); err != nil || calls != 1 || !c.Snapshot().EqualNames(names[:40]) {
		t.Fatalf("single-pass publication: calls=%d err=%v", calls, err)
	}
}
