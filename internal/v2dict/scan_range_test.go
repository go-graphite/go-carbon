package v2dict

import (
	"fmt"
	"slices"
	"testing"
)

// TestScanRangeMatchesNames: the ranges from Bounds, merged k-way, list
// exactly Names' live names and deleted names, twice over the same view.
func TestScanRangeMatchesNames(t *testing.T) {
	d, err := Open(t.TempDir(), Options{Shards: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var batch []NewName
	for i := range 3000 {
		batch = append(batch, NewName{Group: fmt.Sprint("g", i%3), VShard: uint16(i % 5), Name: fmt.Sprintf("a%d.b%d", i%17, i)})
	}
	if err := d.AppendBatch(batch[:2000]); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.AppendBatch(batch[2000:]); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3000; i += 7 {
		if _, err := d.Delete(batch[i].Group, batch[i].VShard, []byte(batch[i].Name)); err != nil {
			t.Fatal(err)
		}
	}
	live, deleted := d.Names(2, nil)
	var want []string
	for _, l := range live {
		want = append(want, l...)
	}
	slices.Sort(want)
	slices.Sort(deleted)
	bounds := d.Bounds(4, nil)
	if len(bounds) != 3 {
		t.Fatalf("bounds %d, want 3", len(bounds))
	}
	var got, gotDeleted []string
	for i := range len(bounds) + 1 {
		var lo, hi []byte
		if i > 0 {
			lo = bounds[i-1]
		}
		if i < len(bounds) {
			hi = bounds[i]
		}
		scan := d.ScanRange(nil, lo, hi)
		for pass := range 2 {
			scan(func(name []byte, del bool) {
				if pass == 1 {
					return
				}
				if del {
					gotDeleted = append(gotDeleted, string(name))
				} else {
					got = append(got, string(name))
				}
			})
		}
	}
	if !slices.Equal(got, want) || !slices.Equal(gotDeleted, deleted) {
		t.Fatalf("listing: %d live %d deleted, want %d %d", len(got), len(gotDeleted), len(want), len(deleted))
	}
}
