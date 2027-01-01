package carbonserver

import (
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"
)

// A snapshot of 48 million records reserves 64 Mi memo slots and caps the name arena at 2.5 GiB, with both allocated lazily.
func TestPerfSnapshotMemoSizing(t *testing.T) {
	memo := newSnapshotAdmissionMemo(48_000_000)
	if slots := len(memo.pages) * memo.slotsPerPage; slots != 64<<20 {
		t.Fatalf("snapshot memo has %d slots, want %d", slots, 64<<20)
	}
	if bytes := len(memo.chunks) * len(*memo.chunks[0]); bytes != 5<<29 {
		t.Fatalf("snapshot memo arena has %d bytes, want %d", bytes, 5<<29)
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

// Repeated admissions for a stored metric use 1 immutable catalogue lookup across 8 points.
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

// With a saved index, the parallel Whisper scan defaults to 1 worker per 4 execution threads, between 2 and 16 workers.
func TestPerfParallelScanWorkers(t *testing.T) {
	listener := &CarbonserverListener{
		trieIndex: true, concurrentIndex: true, whisperData: "whisper",
		fileListCache: "file-list", fileListCacheVersion: FLCVersion2,
	}
	index := &trieIndex{snapshot: new(indexSnapshot)}
	update := &fileListUpdate{listener: listener, fileIndex: &fileIndex{trieIdx: index}, trieIdx: index}
	previous := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(previous)
	for _, fixture := range []struct{ threads, workers int }{{1, 2}, {32, 8}, {96, 16}} {
		runtime.GOMAXPROCS(fixture.threads)
		if got := update.scanWorkers(listener.whisperData); got != fixture.workers {
			t.Errorf("%d execution threads start %d scan workers, want %d", fixture.threads, got, fixture.workers)
		}
	}
}

// A compiled glob state uses at most 40 bytes for the character set covering 256 byte values and the epsilon transition.
func TestPerfGlobCharacterSetSize(t *testing.T) {
	state := new(gstate)
	if size := unsafe.Sizeof(state.c); size > 40 {
		t.Fatalf("glob character set occupies %d bytes, want at most 40", size)
	}
}
