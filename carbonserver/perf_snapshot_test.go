package carbonserver

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// spec: Validating a 4 MiB mapped snapshot file allocates less than 1 MiB on the Go heap.
func TestPerfMappedSnapshotHeap(t *testing.T) {
	dir := t.TempDir()
	const name = "snapshot.fst"
	contents := make([]byte, 4<<20)
	contents[len(contents)-1] = 42
	if err := os.WriteFile(filepath.Join(dir, name), contents, 0600); err != nil {
		t.Fatal(err)
	}
	expected := snapshotFile{Name: name, Size: int64(len(contents)), SHA256: sha256.Sum256(contents)}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	mapped, err := mapSnapshotFile(dir, expected)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := mapped.Unmap(); err != nil {
			t.Error(err)
		}
	}()
	if len(mapped) != len(contents) || mapped[len(mapped)-1] != 42 {
		t.Fatal("mapping does not cover the complete snapshot file")
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 1<<20 {
		t.Fatalf("mapping allocated %d bytes, want less than 1 MiB", allocated)
	}
}

// spec: A snapshot retains row hashes for at most 4 namespace prefixes and reuses them on repeated requests.
func TestPerfNamespaceHashCache(t *testing.T) {
	snapshot := namespaceHashesSnapshot(t, []string{"a.x.y", "b.x.y", "c.x.y", "d.x.y", "e.x.y", "f.x.y"})
	for offset, prefix := range []string{"a", "b", "c", "d", "e", "f"} {
		first, err := snapshot.namespaceHashes(prefix)
		if err != nil {
			t.Fatal(err)
		}
		again, err := snapshot.namespaceHashes(prefix)
		if err != nil || (first == again) != (offset < 4) {
			t.Fatalf("prefix %q reused row hashes: %t, err: %v", prefix, first == again, err)
		}
	}
	if got := snapshot.hashesCached.Load(); got != 4 {
		t.Fatalf("retained %d hash prefixes, want 4", got)
	}
}

// spec: Namespace hashing can run in parallel on an eight-thread host, uses at most 8 workers, and leaves at least half the execution threads free on multi-threaded hosts.
func TestPerfNamespaceHashWorkers(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, threads := range []int{1, 2, 3, 6, 8, 16, 32, 96} {
		runtime.GOMAXPROCS(threads)
		minimum, maximum := 1, min(8, max(1, threads/2))
		if threads >= 8 {
			minimum = 2
		}
		if got := namespaceHashesWorkers(); got < minimum || got > maximum {
			t.Fatalf("namespace hashing uses %d workers with %d threads, want %d–%d", got, threads, minimum, maximum)
		}
	}
}
