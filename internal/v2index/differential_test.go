package v2index

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// The front-coded index must answer exactly like the plain-string index it
// replaced (oldindex_test.go): names, EqualNames, MatchPaths and VisitPaths,
// after random adds, removes and recreations, at every block boundary shape.
func TestFrontCodedMatchesOldIndex(t *testing.T) {
	ctx := context.Background()
	collect := func(f func(context.Context, string, func(string) error) error, glob string) []string {
		var out []string
		if err := f(ctx, glob, func(p string) error { out = append(out, p); return nil }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for seed := int64(1); seed <= 24; seed++ {
		rng := rand.New(rand.NewSource(seed))
		name := func() string {
			// Long shared prefixes and short tails exercise front coding.
			parts := make([]string, 1+rng.Intn(5))
			for i := range parts {
				parts[i] = strings.Repeat(string(rune('a'+rng.Intn(3))), 1+rng.Intn(3)) + fmt.Sprint(rng.Intn(4))
			}
			return strings.Join(parts, ".")
		}
		var nc Catalog
		var oc oldCatalog
		t.Cleanup(nc.Close)
		for revision := uint64(1); revision <= 120; revision++ {
			var add, remove []string
			for range rng.Intn(1 + rng.Intn(200)) {
				add = append(add, name())
			}
			live := slices.Collect(oc.Snapshot().Names())
			for _, n := range live {
				if rng.Intn(20) == 0 {
					remove = append(remove, n)
				}
			}
			for range rng.Intn(3) {
				remove = append(remove, name()) // often not live
			}
			if len(add) > 0 && rng.Intn(4) == 0 {
				remove = append(remove, add[rng.Intn(len(add))]) // removal wins within a batch
			}
			var nerr, oerr error
			if revision%37 == 1 {
				nerr, oerr = nc.Publish(revision, add), oc.Publish(revision, add)
			} else {
				nerr, oerr = nc.Apply(revision, add, remove), oc.Apply(revision, add, remove)
			}
			if (nerr == nil) != (oerr == nil) {
				t.Fatalf("seed %d rev %d: errors differ: %v vs %v", seed, revision, nerr, oerr)
			}
			if rng.Intn(3) == 0 {
				for nc.settle(); nc.job != nil; nc.settle() {
				}
			}
			ns, os := nc.Snapshot(), oc.Snapshot()
			want := slices.Collect(os.Names())
			if ns.Len() != os.Len() || ns.Revision() != os.Revision() || !slices.Equal(slices.Collect(ns.Names()), want) || !ns.EqualNames(want) {
				t.Fatalf("seed %d rev %d: names differ", seed, revision)
			}
			for li, l := range ns.levels {
				names := levelNames(&level{run: l.run}) // positions include removed names
				for range min(4, len(names)) {
					if i := rng.Intn(len(names)); string(l.at(i, nil)) != names[i] {
						t.Fatalf("seed %d rev %d: level %d at(%d) differs", seed, revision, li, i)
					}
				}
			}
			for range 10 {
				glob := randomGlob(rng)
				if rng.Intn(3) == 0 && len(want) > 0 {
					glob = strings.ReplaceAll(want[rng.Intn(len(want))], ".", "/") // exact find
				}
				if a, b := collect(ns.MatchPaths, glob), collect(os.MatchPaths, glob); !slices.Equal(a, b) {
					t.Fatalf("seed %d rev %d glob %q: match %v, old %v", seed, revision, glob, a, b)
				}
				if a, b := collect(ns.VisitPaths, glob), collect(os.VisitPaths, glob); !slices.Equal(a, b) {
					t.Fatalf("seed %d rev %d glob %q: visit %v, old %v", seed, revision, glob, a, b)
				}
			}
		}
	}
}

// settle waits for the background base merge and installs it.
func (c *Catalog) settle() { c.install(c.Snapshot(), true) }

// Apply never runs the base merge: heap levels stay below 1/levelFanout of
// the base and the merge is installed by the next writer call or settle.
func TestBaseMergeInstalls(t *testing.T) {
	var c Catalog
	defer c.Close()
	name := func(i, salt int) string { return fmt.Sprintf("app%d.host%04d.metric%d.%d", i%7, i, salt, i%13) }
	var first, add []string
	for i := range 64000 {
		first = append(first, name(i, 1))
	}
	for i := range 10000 {
		add = append(add, name(i, 2))
	}
	if err := c.Publish(1, first); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(add); i += 1000 {
		if err := c.Apply(uint64(2+i/1000), add[i:i+1000], nil); err != nil {
			t.Fatal(err)
		}
	}
	for c.settle(); c.job != nil; c.settle() {
	}
	s := c.Snapshot()
	if s.Len() != 74000 || s.levels[0].n <= 64000 {
		t.Fatalf("merge not installed: levels=%d len=%d", s.Levels(), s.Len())
	}
	checkLevels(t, s)
}
