package downsize

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// spec: Redo history stores an eight-million-name range in one entry and invalidating one ordinal preserves its neighbors.
func TestPerfRedoOrdinalIndex(t *testing.T) {
	t.Parallel()
	var history syncRedoHistory
	history.add(2, syncRedoRange{0, 7_999_999})
	entries := len(history.wide[2])
	for _, keys := range history.blocks {
		entries += len(keys[2])
	}
	if entries != 1 || !history.contains(2, 0) || !history.contains(2, 7_999_999) {
		t.Fatalf("eight-million-name range stored in %d entries or missing an endpoint", entries)
	}
	history.add(1, syncRedoRange{4095, 4096})
	history.invalidate([]int64{4096})
	if history.contains(1, 4096) || history.contains(2, 4096) || !history.contains(1, 4095) || !history.contains(2, 4097) {
		t.Fatal("invalidation missed a range or erased a neighbor")
	}
}

// spec: A clean redo batch records its receipt without taking the history mutex even with 1 older scope present.
func TestPerfCleanRedoSkipsHistory(t *testing.T) {
	t.Parallel()
	guard := newSyncRedoGuard(&syncJournal{})
	guard.seen.add(1, syncRedoRange{1, 1})
	ctx := redoBatchContext(t.Context(), []string{"metric"}, []int64{2})
	batch := ctx.Value(syncRedoContextKey{}).(*syncRedoBatch)
	batch.work = []syncRedoWork{{Keys: []uint64{2}, IDs: []syncRedoRange{{2, 2}}}}
	guard.mu.Lock()
	finished := make(chan []syncRedoWork, 1)
	go func() { finished <- guard.cleanWork(ctx, syncRow{}) }()
	select {
	case work := <-finished:
		guard.mu.Unlock()
		if len(work) != 1 || len(work[0].IDs) != 1 || work[0].IDs[0].First != 2 {
			t.Fatalf("lost clean receipt: %+v", work)
		}
	case <-time.After(500 * time.Millisecond):
		guard.mu.Unlock()
		<-finished
		t.Fatal("clean batch waited for the history mutex")
	}
}

// spec: Reopening 64 represented wave journals with 512 extra source rows needs at most 16 extra allocations.
func TestPerfRepresentedWaveScan(t *testing.T) {
	state := t.TempDir()
	rows := make([]syncRow, 64)
	for index := range rows {
		rows[index] = syncRow{Kind: "missing-wave", Source: "donor", Round: index + 1}
		path := filepath.Join(state, fmt.Sprintf("missing-batch-r%d-s0.jsonl", index+1))
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	controller := syncer{o: syncOptions{state: state, from: []string{"donor"}}, j: &syncJournal{rows: rows}}
	replay := func() float64 {
		return testing.AllocsPerRun(3, func() {
			if err := controller.recoverMissingWaves(0, nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	baseline := replay()
	controller.j.rows = append(controller.j.rows, make([]syncRow, 512)...)
	for index := len(rows); index < len(controller.j.rows); index++ {
		controller.j.rows[index].Source = "donor"
	}
	if added := replay() - baseline; added > 16 {
		t.Fatalf("adding 512 source rows behind 64 waves cost %.0f extra allocations", added)
	}
}

// spec: A running sync adopts a 200-byte-per-second ceiling on its first 5-second rate poll without restarting.
func TestPerfLiveRatePoll(t *testing.T) {
	t.Parallel()
	state := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		limiter := &syncRateLimit{bytesPerSecond: 300}
		stop := watchRateControl(t.Context(), state, limiter, syncRatePollInterval)
		defer stop()
		synctest.Wait()
		if err := writeSyncRateControl(state, 200, "test"); err != nil {
			t.Fatal(err)
		}
		check := func(want int64) {
			t.Helper()
			limiter.mu.Lock()
			defer limiter.mu.Unlock()
			if got := limiter.bytesPerSecond; got != want {
				t.Fatalf("rate = %d, want %d", got, want)
			}
		}
		time.Sleep(5*time.Second - time.Nanosecond)
		synctest.Wait()
		check(300)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		check(200)
	})
}

// spec: Sync journal replay can use at least half the execution threads up to its ceiling of 32 decoding workers, without oversubscribing threads.
func TestPerfSyncJournalReplayWorkers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	const replayRows = 128
	data := "{\"kind\":\"header\",\"identity\":\"test\"}\n" + strings.Repeat("{\"kind\":\"missing-wave\"}\n", replayRows)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(t.TempDir(), "events"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	stdout := os.Stdout
	os.Stdout = log
	defer func() { os.Stdout = stdout }()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	for _, threads := range []int{4, 40} {
		runtime.GOMAXPROCS(threads)
		journal, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		state := &syncJournal{}
		next, err := replaySyncJournal(journal, path, "test", 0, state)
		journal.Close()
		if err != nil {
			t.Fatal(err)
		}
		if next != int64(len(data)) || len(state.rows) != replayRows+1 {
			t.Fatalf("replayed %d rows at offset %d, want %d at %d", len(state.rows), next, replayRows+1, len(data))
		}
	}
	if _, err := log.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(log)
	for _, threads := range []int{4, 40} {
		var event struct{ Workers int }
		if err := decoder.Decode(&event); err != nil || event.Workers < min(32, (threads+1)/2) || event.Workers > min(32, threads) {
			t.Fatalf("%d threads: replay workers=%d outside CPU envelope: %v", threads, event.Workers, err)
		}
	}
}

// spec: Replay of 262144 duplicate redo ranges allocates less than 8 MiB of merge scratch.
func TestPerfRedoReplayMergeScratch(t *testing.T) {
	ranges := make([]syncRedoRange, 1<<16)
	for index := range ranges {
		ranges[index] = syncRedoRange{1, math.MaxInt32}
	}
	row := syncRow{Work: []syncRedoWork{{Keys: []uint64{1}, IDs: ranges}}}
	journal := &syncJournal{rows: []syncRow{row, row, row, row}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	guard := newSyncRedoGuard(journal)
	runtime.ReadMemStats(&after)
	if bytes := after.TotalAlloc - before.TotalAlloc; bytes >= 8<<20 {
		t.Fatalf("redo replay allocated %d bytes, want less than 8 MiB", bytes)
	}
	if !guard.seen.contains(1, 1) || !guard.seen.contains(1, math.MaxInt32) {
		t.Fatal("replay lost a duplicate receipt")
	}
}
