package carbonserver

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// Validating a 4 MiB mapped snapshot file allocates less than 1 MiB on the Go heap.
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

// A snapshot retains row hashes for at most 4 namespace prefixes and reuses them on repeated requests.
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

// Namespace hashing splits at 1 million rows and allows 1 worker per 2 execution threads, between 1 and 8 workers.
func TestPerfNamespaceHashWorkers(t *testing.T) {
	if got := namespaceHashesSplitMin; got != 1_000_000 {
		t.Fatalf("namespace hash split threshold = %d rows", got)
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, fixture := range []struct{ threads, workers int }{{1, 1}, {6, 3}, {32, 8}} {
		runtime.GOMAXPROCS(fixture.threads)
		if got := namespaceHashesWorkers(); got != fixture.workers {
			t.Fatalf("namespace hash workers with %d threads = %d, want %d", fixture.threads, got, fixture.workers)
		}
	}
}
