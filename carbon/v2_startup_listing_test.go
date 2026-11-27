package carbon

import (
	"fmt"
	"runtime"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2index"
)

// TestV2StartupListingMemoryBound: the startup publication of a 1M-name
// dictionary allocates less than twice its front-coded run, so it streams
// the listing; materializing it (Names + MergeNames + Publish) allocates a
// string and slice headers per name and fails this bound.
func TestV2StartupListingMemoryBound(t *testing.T) {
	if testing.Short() {
		t.Skip("1M names")
	}
	d, err := v2dict.Open(t.TempDir(), v2dict.Options{Shards: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const total = 1 << 20
	names := make([]string, 0, total)
	batch := make([]v2dict.NewName, 0, 1<<16)
	for i := range total {
		name := fmt.Sprintf("app%02d.host%04d.disk.sd%c.metric%d", i%13, i%4099, 'a'+i%7, i)
		names = append(names, name)
		batch = append(batch, v2dict.NewName{Group: fmt.Sprint("g", i%4), VShard: uint16(i % 24), Name: name})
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
	var c v2index.Catalog
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := publishV2Dict(&c, 1, d); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	if !c.Snapshot().EqualNames(names) {
		t.Fatal("published names differ from the dictionary's")
	}
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("run %d B, publication allocated %d B (%.2fx)", runBytes, alloc, float64(alloc)/float64(runBytes))
	if alloc > 2*uint64(runBytes) {
		t.Fatalf("startup publication allocated %d B, more than twice its %d B run", alloc, runBytes)
	}
}
