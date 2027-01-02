package carbonserver

import (
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"
)

// spec: For a snapshot of 48 million records, the lazy admission memo budgets at most 512 MiB for slot storage and 2.5 GiB for names, and allocates neither payload before use.
func TestPerfSnapshotMemoSizing(t *testing.T) {
	memo := newSnapshotAdmissionMemo(48_000_000)
	if bytes := uint64(len(memo.pages)) * uint64(memo.slotsPerPage) * uint64(unsafe.Sizeof(atomic.Uint64{})); bytes == 0 || bytes > 512<<20 {
		t.Fatalf("snapshot memo budgets %d bytes for slots, want a positive budget of at most 512 MiB", bytes)
	}
	if bytes := uint64(len(memo.chunks)) * uint64(snapshotAdmissionChunkSize); bytes == 0 || bytes > 5<<29 {
		t.Fatalf("snapshot memo budgets %d bytes for names, want a positive budget of at most 2.5 GiB", bytes)
	}
	for page := range memo.pages {
		if memo.pages[page].Load() != nil {
			t.Fatal("snapshot memo allocated a page before use")
		}
	}
	for _, chunk := range memo.chunks {
		if chunk != nil {
			t.Fatal("snapshot memo allocated an arena chunk before use")
		}
	}
}

// spec: Repeated admissions for a stored metric use 1 immutable catalogue lookup across 8 points.
func TestPerfSnapshotAdmissionMemo(t *testing.T) {
	const name = "namespace.metric"
	index := newAdmissionTestTrie(t, []string{name}, true, nil)
	listener := NewCarbonserverListener(nil)
	listener.UpdateFileIndex(&fileIndex{trieIdx: index})
	for range 8 {
		found, err := index.snapshot.containsMetricForAdmission(name, ".wsp")
		if err != nil || !found {
			t.Fatalf("expected stored metric: found=%t err=%v", found, err)
		}
	}
	hits := atomic.LoadUint64(&listener.metrics.SnapshotAdmissionMemoHit)
	misses := atomic.LoadUint64(&listener.metrics.SnapshotAdmissionMemoMiss)
	if hits != 7 || misses != 1 {
		t.Fatalf("snapshot admissions: %d memo hits and %d FST lookups, want 7 and 1", hits, misses)
	}
}

// spec: Default saved-index Whisper scans use parallel workers but leave at least half the execution threads free above 4 threads and use at most 16 workers on any host.
func TestPerfParallelScanWorkers(t *testing.T) {
	listener := &CarbonserverListener{
		trieIndex: true, concurrentIndex: true, whisperData: "whisper",
		fileListCache: "file-list", fileListCacheVersion: FLCVersion2,
	}
	index := &trieIndex{snapshot: new(indexSnapshot)}
	update := &fileListUpdate{listener: listener, fileIndex: &fileIndex{trieIdx: index}, trieIdx: index}
	previous := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(previous)
	for _, threads := range []int{1, 2, 4, 5, 8, 32, 96, 192} {
		runtime.GOMAXPROCS(threads)
		limit := min(16, max(2, threads/2))
		if got := update.scanWorkers(listener.whisperData); got < 2 || got > limit {
			t.Errorf("%d execution threads start %d scan workers, want 2–%d", threads, got, limit)
		}
	}
}

// spec: A compiled glob state uses at most 40 bytes for the character set covering 256 byte values and the epsilon transition.
func TestPerfGlobCharacterSetSize(t *testing.T) {
	state := new(gstate)
	if size := unsafe.Sizeof(state.c); size > 40 {
		t.Fatalf("glob character set occupies %d bytes, want at most 40", size)
	}
}
