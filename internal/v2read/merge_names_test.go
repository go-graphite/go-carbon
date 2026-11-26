package v2read

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// TestMergeNamesMatchesSort pins MergeNames to the sort+compact it replaces.
func TestMergeNamesMatchesSort(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	// The last case is large enough to merge in parallel name spans.
	for _, c := range []struct{ k, per, space int }{{0, 50, 300}, {1, 50, 300}, {2, 50, 300}, {3, 50, 300}, {7, 50, 300}, {16, 50, 300}, {97, 50, 300}, {64, 8000, 400000}} {
		k := c.k
		lists := make([][]string, k)
		var all []string
		for i := range lists {
			for range rng.Intn(c.per) {
				lists[i] = append(lists[i], fmt.Sprintf("a.%d.b", rng.Intn(c.space)))
			}
			slices.Sort(lists[i])
			lists[i] = slices.Compact(lists[i])
			all = append(all, lists[i]...)
		}
		slices.Sort(all)
		want := slices.Compact(all)
		if got := MergeNames(lists...); !slices.Equal(got, want) {
			t.Fatalf("k=%d: got %d names, want %d", k, len(got), len(want))
		}
	}
}
