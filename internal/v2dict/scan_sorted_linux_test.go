//go:build linux

package v2dict

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func TestScanSortedReleasesCompactPages(t *testing.T) {
	d, err := Open(t.TempDir(), Options{NoMerge: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rng := rand.New(rand.NewPCG(1, 2))
	for range 2 {
		batch := make([]NewName, 4096)
		for i := range batch {
			batch[i] = NewName{Group: "g", Name: fmt.Sprintf("metric.%016x.%016x", rng.Uint64(), rng.Uint64())}
		}
		if err := d.AppendBatch(batch); err != nil {
			t.Fatal(err)
		}
		if err := d.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.MergeAll(); err != nil {
		t.Fatal(err)
	}
	l := d.snap.Load().levels[0]
	if !l.compact {
		t.Fatal("expected a compact level")
	}

	var sample byte
	pageSize := syscall.Getpagesize()
	for offset := 0; offset < l.dataLen; offset += pageSize {
		sample ^= l.m[offset]
	}
	before := mappedRSS(t, l.path)
	if before < 2*pageSize {
		t.Fatalf("warm mapping RSS = %d bytes (sample %#x)", before, sample)
	}

	count := 0
	d.ScanSorted()(func(_ []byte, _ bool) {
		if count == 0 {
			if got := mappedRSS(t, l.path); before-got < pageSize {
				t.Fatalf("mapping RSS during scan = %d bytes, before = %d", got, before)
			}
		}
		count++
	})
	if count != 8192 {
		t.Fatalf("scan emitted %d names, want 8192", count)
	}
}

func mappedRSS(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open("/proc/self/smaps")
	if os.IsNotExist(err) || os.IsPermission(err) {
		t.Skipf("cannot read mapping RSS: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sum, matched := 0, false
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		line := lines.Text()
		if addr, _, _ := strings.Cut(line, " "); strings.Contains(addr, "-") {
			matched = strings.HasSuffix(line, " "+path)
		}
		if matched && strings.HasPrefix(line, "Rss:") {
			kib, err := strconv.Atoi(strings.Fields(line)[1])
			if err != nil {
				t.Fatal(err)
			}
			sum += kib * 1024
		}
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	return sum
}
