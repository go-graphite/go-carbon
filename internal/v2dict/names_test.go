package v2dict

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

// TestDictNames lists live names per scope in sorted order and deleted names,
// across groups, vshards, flushed levels, the append level and a reopen; a
// revived name is live again.
func TestDictNames(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{Shards: 2})
	if err != nil {
		t.Fatal(err)
	}
	add := func(group string, vshard uint16, names ...string) {
		t.Helper()
		var batch []NewName
		for _, n := range names {
			batch = append(batch, NewName{Group: group, VShard: vshard, Name: n})
		}
		if err := d.AppendBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	del := func(group string, vshard uint16, name string) {
		t.Helper()
		if ok, err := d.Delete(group, vshard, []byte(name)); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	add("a", 0, "z.one", "b.two", "m.three")
	add("a", 3, "c.four")
	add("b", 1, "d.five", "e.six")
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	del("a", 0, "m.three")
	del("b", 1, "e.six")
	del("a", 3, "c.four")
	add("a", 3, "c.four") // revived
	add("b", 1, "f.seven")
	check := func(what string) {
		t.Helper()
		live, deleted := d.Names(3, nil)
		var all []string
		for _, l := range live {
			if !slices.IsSorted(l) {
				t.Fatalf("%s: scope not sorted: %v", what, l)
			}
			all = append(all, l...)
		}
		slices.Sort(all)
		slices.Sort(deleted)
		if want := []string{"b.two", "c.four", "d.five", "f.seven", "z.one"}; !slices.Equal(all, want) {
			t.Fatalf("%s: live %v, want %v", what, all, want)
		}
		if want := []string{"e.six", "m.three"}; !slices.Equal(deleted, want) {
			t.Fatalf("%s: deleted %v, want %v", what, deleted, want)
		}
		// A prefix (find before discovery is published) lists the same
		// entries with that prefix, deleted ones apart.
		for _, prefix := range []string{"", "c.", "e", "m.three", "z.one.x"} {
			live, deleted := d.Names(2, []byte(prefix))
			var got []string
			for _, l := range live {
				got = append(got, l...)
			}
			slices.Sort(got)
			var want, wantDeleted []string
			for _, n := range all {
				if strings.HasPrefix(n, prefix) {
					want = append(want, n)
				}
			}
			for _, n := range []string{"e.six", "m.three"} {
				if strings.HasPrefix(n, prefix) {
					wantDeleted = append(wantDeleted, n)
				}
			}
			slices.Sort(deleted)
			if !slices.Equal(got, want) || !slices.Equal(deleted, wantDeleted) {
				t.Fatalf("%s: prefix %q: live %v deleted %v, want %v %v", what, prefix, got, deleted, want, wantDeleted)
			}
		}
	}
	check("open")
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err = Open(dir, Options{Shards: 2}); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	check("reopen")
}

// Each scope occupies exactly one compact block, so a decode counts a
// scope visit by the dictionary path used before discovery is published.
func TestDictFindPrefixScopeWork(t *testing.T) {
	d, err := Open(t.TempDir(), Options{Shards: 4, NoMerge: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const scopes = 64
	var batch []NewName
	for shard := range scopes {
		namespace := "z"
		if shard == 7 || shard == 61 {
			namespace = "a"
		}
		for i := range defaultBlockEntries {
			batch = append(batch, NewName{
				Group: "placement", VShard: uint16(shard),
				Name: fmt.Sprintf("%s.%02d.%02d", namespace, i, shard),
			})
		}
	}
	if err := d.AppendBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	d.Merge()
	filter := d.PrepareScopePrefixFilter(4)
	if filter == nil {
		t.Fatal("filter was not built")
	}
	var visited atomic.Int32
	testHook = func(point string) error {
		if point == "block-decode" {
			visited.Add(1)
		}
		return nil
	}
	defer func() { testHook = nil }()
	for _, tc := range []struct {
		glob, prefix  string
		scopes, names int
	}{
		{"a/00/*", "a.00.", 2, 2},
		{"0/*", "0.", 0, 0},
		{"*", "", scopes, len(batch)},
	} {
		visited.Store(0)
		live, deleted := d.NamesWithScopePrefixFilter(4, []byte(tc.prefix), filter)
		names := 0
		for _, scope := range live {
			names += len(scope)
		}
		if names != tc.names || len(deleted) != 0 {
			t.Errorf("%s: %d live, %d deleted, want %d live", tc.glob, names, len(deleted), tc.names)
		}
		if got := int(visited.Load()); got != tc.scopes {
			t.Errorf("%s: visited %d scopes, want %d", tc.glob, got, tc.scopes)
		}
	}
}

// A narrow path lies inside every scope's lexical bounds, but only two
// scopes contain it. The filter must preserve tombstone precedence and skip
// the other scopes, including scopes that start inside a compression block.
func TestDictFindScopePrefixFilter(t *testing.T) {
	d, err := Open(t.TempDir(), Options{Shards: 4, NoMerge: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const scopes = 64
	var batch []NewName
	for shard := range scopes {
		for i := range blockEntries - 1 {
			ns := "a"
			if i >= blockEntries/2 {
				ns = "z"
			}
			batch = append(batch, NewName{
				Group: "placement", VShard: uint16(shard),
				Name: fmt.Sprintf("parent.%s.%03d", ns, i),
			})
		}
		if shard == 7 || shard == 61 {
			batch = append(batch, NewName{
				Group: "placement", VShard: uint16(shard),
				Name: fmt.Sprintf("parent.middle.%02d", shard),
			})
		}
	}
	if err := d.AppendBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	d.Merge()
	filter := d.PrepareScopePrefixFilter(3)
	if filter == nil {
		t.Fatal("filter was not built")
	}
	if ok, err := d.Delete("placement", 61, []byte("parent.middle.61")); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.AppendBatch([]NewName{{Group: "placement", VShard: 33, Name: "parent.middle.new"}}); err != nil {
		t.Fatal(err)
	}

	var decodes atomic.Int32
	testHook = func(point string) error {
		if point == "block-decode" {
			decodes.Add(1)
		}
		return nil
	}
	defer func() { testHook = nil }()
	names := func(filter *ScopePrefixFilter, prefix string) (live, deleted []string) {
		byScope, deleted := d.NamesWithScopePrefixFilter(4, []byte(prefix), filter)
		for _, scope := range byScope {
			live = append(live, scope...)
		}
		slices.Sort(live)
		slices.Sort(deleted)
		return live, deleted
	}
	for _, prefix := range []string{"parent.middle.", "parent.middle.07", "parent.middle.missing", "parent.", ""} {
		decodes.Store(0)
		wantLive, wantDeleted := names(nil, prefix)
		without := decodes.Swap(0)
		live, deleted := names(filter, prefix)
		if !slices.Equal(live, wantLive) || !slices.Equal(deleted, wantDeleted) {
			t.Fatalf("prefix %q: got %v live and %v deleted, want %v live and %v deleted",
				prefix, live, deleted, wantLive, wantDeleted)
		}
		if prefix == "parent.middle." {
			t.Logf("decoded %d blocks with filter and %d without", decodes.Load(), without)
			if without < scopes || decodes.Load() > without/4 {
				t.Fatalf("decoded %d blocks with filter and %d without", decodes.Load(), without)
			}
		}
	}
	if err := d.MergeAll(); err != nil {
		t.Fatal(err)
	}
	live, deleted := names(filter, "parent.middle.")
	if !slices.Equal(live, []string{"parent.middle.07", "parent.middle.new"}) ||
		!slices.Equal(deleted, []string{"parent.middle.61"}) {
		t.Fatalf("replacement level: live %v, deleted %v", live, deleted)
	}
}
