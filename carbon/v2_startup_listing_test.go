package carbon

import (
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2index"
)

// TestV2StartupListingMemoryBound measures reopen and publication of a
// compact dictionary with the full vshard count, including iterator
// workspace. Rebuilding the input view for parallel ranges multiplies it.
func TestV2StartupListingMemoryBound(t *testing.T) {
	if testing.Short() {
		t.Skip("1M names")
	}
	dir := t.TempDir()
	options := v2dict.Options{Shards: 8, BufferBytes: 32 << 20, NoMerge: true}
	d, err := v2dict.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	const total = 1 << 20
	names := make([]string, 0, total)
	batch := make([]v2dict.NewName, 0, 1<<16)
	for i := range total {
		name := fmt.Sprintf("app%02d.cluster.prod.requests.responder.host%04d.m%07d", i%13, i%4099, i)
		names = append(names, name)
		batch = append(batch, v2dict.NewName{Group: "local", VShard: uint16(i % 4096), Name: name})
		if len(batch) == cap(batch) {
			if err := d.AppendBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	d.Merge()
	if err := d.MergeAll(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	runBytes := 0
	for i, name := range names {
		shared := 0
		if i%32 != 0 {
			for shared < len(name) && shared < len(names[i-1]) && name[shared] == names[i-1][shared] {
				shared++
			}
		}
		runBytes += 2 + len(name) - shared // both lengths fit one varint byte here
	}
	runBytes += total / 32 * (strconv.IntSize / 8) // block offsets
	var c v2index.Catalog
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	d, err = v2dict.Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := publishV2Dict(&c, 1, d, nil); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if !c.Snapshot().EqualNames(names) {
		t.Fatal("published names differ from the dictionary's")
	}
	alloc := after.TotalAlloc - before.TotalAlloc
	const workspacePerName = 14
	t.Logf("run %d B, reopen and publication allocated %d B (%.1f B/name)", runBytes, alloc, float64(alloc)/total)
	if bound := uint64(runBytes + total*workspacePerName); alloc > bound {
		t.Fatalf("reopen and publication allocated %d B, exceeds %d B (%d B/name workspace)", alloc, bound, workspacePerName)
	}
}
