package v2dict

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestDictRebuildTiming times the dictionary side of a discovery rebuild:
// every live name of every vshard of one group, from the reopened (mmapped,
// merged) levels, in sorted order per vshard, copied out as discovery would.
// Opt in with V2_DICT_REBUILD_N=<names>; one name in 16 is deleted.
func TestDictRebuildTiming(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("V2_DICT_REBUILD_N"))
	if n <= 0 {
		t.Skip("set V2_DICT_REBUILD_N")
	}
	const vshards = 1024
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	batch := make([]NewName, 0, 256)
	for i := range n {
		vs := uint16(i % vshards)
		batch = append(batch, NewName{Group: "test", VShard: vs, Name: fmt.Sprintf("dc%d.host-%05d.cpu.core-%02d.metric_%d", i%7, i/97, i%13, i)})
		if len(batch) == cap(batch) || i == n-1 {
			if err := d.AppendBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch = batch[:0]
		}
	}
	for i := 0; i < n; i += 16 {
		name := fmt.Sprintf("dc%d.host-%05d.cpu.core-%02d.metric_%d", i%7, i/97, i%13, i)
		if _, err := d.Delete("test", uint16(i%vshards), []byte(name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := d.MergeAll(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	for _, procs := range []int{1, 4} {
		for round := range 2 {
			runtime.GC()
			start := time.Now()
			d, err := Open(dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			opened := time.Since(start)
			var mu sync.Mutex
			total := 0
			var wg sync.WaitGroup
			for p := range procs {
				wg.Go(func() {
					var names []string
					for vs := p; vs < vshards; vs += procs {
						for name, e := range d.Entries("test", uint16(vs)) {
							if !e.Deleted() {
								names = append(names, string(name))
							}
						}
					}
					mu.Lock()
					total += len(names)
					mu.Unlock()
				})
			}
			wg.Wait()
			elapsed := time.Since(start)
			if want := n - (n+15)/16; total != want {
				t.Fatalf("live names %d, want %d", total, want)
			}
			fmt.Printf("DICT_REBUILD names=%d live=%d procs=%d round=%d open=%s total=%s ns_per_name=%.1f\n", n, total, procs, round, opened, elapsed, float64(elapsed.Nanoseconds())/float64(n))
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
