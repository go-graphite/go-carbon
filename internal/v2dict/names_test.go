package v2dict

import (
	"slices"
	"strings"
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
