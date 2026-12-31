package carbonserver

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
)

func overlayListener(t *testing.T, cache, root string) *CarbonserverListener {
	l := unstartedOverlayListener(t, cache, root)
	l.WarmupIndex()
	l.WaitForWarmup()
	return l
}

func unstartedOverlayListener(t *testing.T, cache, root string) *CarbonserverListener {
	t.Helper()
	l := NewCarbonserverListener(nil)
	l.SetWhisperData(root)
	l.SetFileListCache(cache)
	l.SetTrieIndex(true)
	l.SetConcurrentIndex(true)
	l.SetRealtimeIndex(100)
	l.SetScanFrequency(time.Hour)
	l.SetQuotaUsageReportFrequency(time.Minute)
	l.SetEstimateSize(func(string) (int64, int64, int64) { return 1024, 4096, 60 })
	l.SetQuotas([]*Quota{{Pattern: "/", Metrics: 1}})
	t.Cleanup(func() { _ = l.Stop() })
	return l
}

func TestPendingNamesGateInitialPublicationAndQuota(t *testing.T) {
	t.Parallel()
	cache, root, _ := snapshotFixture(t)
	first := overlayListener(t, cache, root)
	id, err := first.CheckpointReadIndex()
	if err != nil {
		t.Fatal(err)
	}
	before := len(first.CurrentFileIndex().trieIdx.allMetrics('.'))
	next := unstartedOverlayListener(t, cache, root)
	next.SetQuotas([]*Quota{{Pattern: "/", Metrics: int64(before + 1)}})
	entered, release := make(chan struct{}), make(chan struct{})
	next.WarmupIndexWithPending(func(gotID string, visit func(string) error, _ func(string) error) error {
		close(entered)
		<-release
		if gotID != id {
			return fmt.Errorf("catalogue identity %q != %q", gotID, id)
		}
		return visit("checkpoint.only")
	})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("warmup did not reach pending checkpoint gate")
	}
	if next.CurrentFileIndex() != nil {
		close(release)
		t.Fatal("published before checkpoint validation completed")
	}
	close(release)
	next.WaitForWarmup()
	if !next.MetricExists("checkpoint.only") || next.RecoveryIndexID() != id {
		t.Fatal("checkpoint name or generation missing at publication")
	}
	if !next.ShouldThrottleMetric(points.OnePoint("another.metric", 1, 1), false) {
		t.Fatal("first publication did not include checkpoint name in quota usage")
	}
}

func TestSnapshotOverlayCheckpoint(t *testing.T) {
	t.Parallel()
	cache, root, _ := snapshotFixture(t)
	first := overlayListener(t, cache, root)
	first.insertRealtimeMetric(first.CurrentFileIndex().trieIdx, "new.persisted")
	first.newMetricsQueue.Add("new.queued")
	id, err := first.CheckpointReadIndex()
	if err != nil || id == "" {
		t.Fatal(id, err)
	}
	if first.newMetricsQueue.Len() != 0 {
		t.Fatal("queued notification not checkpointed")
	}
	next := overlayListener(t, cache, root)
	ti := next.CurrentFileIndex().trieIdx
	_, files, _, _, _, _, _, _ := ti.countNodes()
	if got := atomic.LoadUint64(&next.metrics.TrieFiles); got != uint64(files) {
		t.Fatalf("bulk snapshot file counter %d != %d", got, files)
	}
	if id != next.RecoveryIndexID() {
		t.Fatal("checkpoint identity changed")
	}
	if got, want := next.CurrentFileIndex().trieIdx.allMetrics('.'), first.CurrentFileIndex().trieIdx.allMetrics('.'); !reflect.DeepEqual(got, want) {
		t.Fatalf("catalogue differs %v != %v", got, want)
	}
	if !next.ShouldThrottleMetric(points.OnePoint("another.metric", 1, 1), false) {
		t.Fatal("initial quota missing")
	}
	next.insertRealtimeMetric(next.CurrentFileIndex().trieIdx, "wal.only")
	if !next.MetricExists("wal.only") {
		t.Fatal("unindexed WAL name missing")
	}
	again, err := next.CheckpointReadIndex()
	if err != nil || again == id {
		t.Fatal("overlay identity did not change", err)
	}
	// The previous generation's in-flight queries remain valid after replacement.
	if !first.MetricExists("new.queued") {
		t.Fatal("old reader invalidated")
	}
	last := overlayListener(t, cache, root)
	if last.RecoveryIndexID() != again || !last.MetricExists("wal.only") {
		t.Fatal("second checkpoint incomplete")
	}
}

func TestPendingNamesReconcileAcrossCatalogGenerations(t *testing.T) {
	t.Parallel()
	cache, root, _ := mutableSnapshotFixture(t)
	first := overlayListener(t, cache, root)
	first.insertRealtimeMetric(first.CurrentFileIndex().trieIdx, "old.overlay")
	id, err := first.CheckpointReadIndex()
	if err != nil {
		t.Fatal(err)
	}
	// Model an independently rebuilt catalog that no longer contains a name
	// the retained checkpoint classified as known. Its old overlay also cannot
	// be installed on this new base. Every pending name must be reconsidered.
	if err := os.Remove(filepath.Join(root, "a", "value.wsp")); err != nil {
		t.Fatal(err)
	}
	w, err := newIndexSnapshotWriter(cache, root)
	if err != nil {
		t.Fatal(err)
	}
	defer w.abort()
	flc, err := NewFileListCache(cache, FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"/current/only.wsp", "/still/known.wsp"} {
		entry := &FLCEntry{Path: name}
		if err := flc.Write(entry); err != nil {
			t.Fatal(err)
		}
		if err := w.append(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := flc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	next := unstartedOverlayListener(t, cache, root)
	next.WarmupIndexWithPending(func(got string, _ func(string) error, reconcile func(string) error) error {
		if got == id {
			return fmt.Errorf("stale generation accepted as identical")
		}
		for _, name := range []string{"a.value", "old.overlay", "still.known", "new.pending", strings.Repeat("x", 8000)} {
			if err := reconcile(name); err != nil {
				return err
			}
		}
		return nil
	})
	next.WaitForWarmup()
	if !next.HasMappedIndex() {
		t.Fatal("reconciled index not published")
	}
	for _, name := range []string{"a.value", "old.overlay", "still.known", "new.pending", "current.only"} {
		if !next.MetricExists(name) {
			t.Fatalf("reconciliation hid %q", name)
		}
	}
	if next.MetricExists(strings.Repeat("x", 8000)) || next.CurrentFileIndex().trieIdx.getFileCount() != 3 {
		t.Fatal("reconciliation inserted an unstorable or already mapped name")
	}
}

func BenchmarkPendingNameReconciliation(b *testing.B) {
	const count = 100000
	paths, names := make([]string, count), make([]string, count)
	for i := range paths {
		paths[i] = fmt.Sprintf("/metrics/service%04d/host%04d/requests/count.wsp", i/1000, i%1000)
		names[i] = strings.ReplaceAll(strings.TrimSuffix(paths[i][1:], ".wsp"), "/", ".")
	}
	l := NewCarbonserverListener(nil)
	l.SetWhisperData("/data")
	ti := newTrie(".wsp", 0, nil)
	ti.snapshot = buildFastPathSnapshot(b, paths, true)
	u := &fileListUpdate{listener: l, trieIdx: ti}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if err := u.reconcilePendingMetric(names[i%count]); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWarmCheckpointNamesSurviveWithoutPendingPoints(t *testing.T) {
	t.Parallel()
	cache, root, _ := snapshotFixture(t)
	first := overlayListener(t, cache, root)
	first.PauseIndexUpdates()
	factory, finish := first.WarmCheckpointMetricLookups()
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			known := factory()
			for i := range 50 {
				name := fmt.Sprintf("warmed.worker%d.metric%d", worker, i)
				if !known(name) || !first.MetricExists(name) {
					t.Errorf("warm name not registered: %s", name)
					return
				}
			}
		})
	}
	wg.Wait()
	if factory()(strings.Repeat("x", 8000)) {
		t.Fatal("unstorable warm name was indexed")
	}
	finish()
	known := factory()
	if known("arrived.after.warmup") || first.MetricExists("arrived.after.warmup") {
		t.Fatal("read-only lookup mutated the checkpoint catalog")
	}
	id, err := first.CheckpointReadIndex()
	if err != nil || id == "" {
		t.Fatal(id, err)
	}
	// The name's points may already be on disk and absent from a pending-point
	// bundle. Discovery must come from the checkpoint catalog in that case.
	next := overlayListener(t, cache, root)
	if next.RecoveryIndexID() != id {
		t.Fatal("checkpoint generation changed")
	}
	for worker := range 4 {
		for i := range 50 {
			if !next.MetricExists(fmt.Sprintf("warmed.worker%d.metric%d", worker, i)) {
				t.Fatal("warm-only name lost on restart", worker, i)
			}
		}
	}
}

func TestSnapshotOverlayRejectsCorruptOrStaleCheckpoint(t *testing.T) {
	t.Parallel()
	cache, root, _ := snapshotFixture(t)
	first := overlayListener(t, cache, root)
	first.insertRealtimeMetric(first.CurrentFileIndex().trieIdx, "overlay.metric")
	if _, err := first.CheckpointReadIndex(); err != nil {
		t.Fatal(err)
	}
	saved, err := readOverlayManifest(overlayManifestPath(cache))
	if err != nil {
		t.Fatal(err)
	}
	// Each case starts with the valid manifest. The checksum case runs last
	// because it also changes the shared checkpoint file.
	for _, kind := range []string{"count", "base", "version", "path", "checksum"} {
		t.Run(kind, func(t *testing.T) {
			m := saved
			switch kind {
			case "checksum":
				if err := os.WriteFile(filepath.Join(filepath.Dir(cache), m.File.Name), []byte("broken"), 0600); err != nil {
					t.Fatal(err)
				}
			case "count":
				m.Records++
			case "base":
				m.Base = "other"
			case "version":
				m.Version++
			case "path":
				m.File.Name = "../escape.flc"
			}
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(overlayManifestPath(cache), raw, 0600); err != nil {
				t.Fatal(err)
			}
			next := overlayListener(t, cache, root)
			if next.RecoveryIndexID() != "" || next.MetricExists("overlay.metric") {
				t.Fatal("invalid overlay published")
			}
			if !next.HasMappedIndex() || !next.MetricExists("a.value") {
				t.Fatal("base fallback lost")
			}
		})
	}
}

func TestCompletedSnapshotInstallsWhenShutdownStarts(t *testing.T) {
	t.Parallel()
	l := savedIndex(t, "existing.metric")
	rewriteCacheVersion(t, l.fileListCache, FLCVersion1)
	l.updateFileList(l.whisperData, nil, nil)
	previous := l.CurrentFileIndex()
	u := newFileListUpdate(l, nil)
	if !u.loadFileListCache(false) || !u.scanFiles(l.whisperData, nil) {
		t.Fatal("scan failed")
	}
	// A notification handled during the first conversion must survive without
	// walking the entire old trie again.
	l.newMetricsQueue.Add("during.scan")
	u.drainRealtimeMetrics()
	u.pruneRealtimeMetrics()
	u.closeFileListCaches()
	if !u.snapshotReady {
		t.Fatal("complete snapshot missing")
	}
	// Shutdown arrives after durable publication but before the live swap.
	l.PauseIndexUpdates()
	u.replaceSnapshot()
	u.publish(l.whisperData, nil)
	if l.CurrentFileIndex() == previous || !l.HasMappedIndex() {
		t.Fatal("durable generation not installed")
	}
	if !l.MetricExists("during.scan") {
		t.Fatal("first conversion lost concurrent notification")
	}
	id, err := l.CheckpointReadIndex()
	if err != nil {
		t.Fatal(err)
	}
	next := overlayListener(t, l.fileListCache, l.whisperData)
	if next.RecoveryIndexID() != id || !next.MetricExists("during.scan") {
		t.Fatal("checkpoint differs from durable base")
	}
}

func TestPendingNamePersistedAfterScanWalkSurvivesPruning(t *testing.T) {
	t.Parallel()
	l := savedIndex(t, "existing.metric")
	l.WarmupIndexWithPending(func(_ string, visit, _ func(string) error) error {
		return visit("wal.only")
	})
	l.WaitForWarmup()
	if !l.MetricExists("wal.only") {
		t.Fatal("pending name was not published")
	}
	u := newFileListUpdate(l, nil)
	if !u.scanFiles(l.whisperData, nil) {
		t.Fatal("scan failed")
	}
	// The walk missed this directory. Persistence then confirms the pending
	// points and removes them from cache before reconciliation checks it.
	writeScanFile(t, filepath.Join(l.whisperData, "wal", "only.wsp"), 0)
	u.pruneRealtimeMetrics()
	if !l.MetricExists("wal.only") {
		t.Fatal("scan pruned a checkpoint name persisted after its walk")
	}
	u.closeFileListCaches()
}

func TestSavedMetricLookupUsesFrozenCatalogue(t *testing.T) {
	t.Parallel()
	cache, root, entries := snapshotFixture(t)
	listener := overlayListener(t, cache, root)
	listener.insertRealtimeMetric(listener.CurrentFileIndex().trieIdx, "overlay.new")
	listener.PauseIndexUpdates()
	lookup := listener.SavedMetricLookup()
	for _, entry := range entries {
		name := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(entry.Path, "/"), ".wsp"), "/", ".")
		if !lookup(name) {
			t.Fatalf("missing saved metric %q", name)
		}
		if lookup(name + ".absent") {
			t.Fatalf("unknown metric accepted %q", name)
		}
	}
	if !lookup("overlay.new") {
		t.Fatal("saved overlay metric classified as new")
	}
	listener.UpdateFileIndex(&fileIndex{trieIdx: newTrie(".wsp", 0, nil)})
	if !lookup("overlay.new") || lookup("after.freeze") {
		t.Fatal("lookup did not retain its frozen catalogue")
	}
}

func TestSavedMetricLookupsAreIndependent(t *testing.T) {
	t.Parallel()
	cache, root, entries := snapshotFixture(t)
	listener := overlayListener(t, cache, root)
	listener.insertRealtimeMetric(listener.CurrentFileIndex().trieIdx, "overlay.new")
	listener.PauseIndexUpdates()
	lookups := listener.SavedMetricLookups()
	listener.UpdateFileIndex(&fileIndex{trieIdx: newTrie(".wsp", 0, nil)})
	var wg sync.WaitGroup
	errs := make(chan string, 4)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lookup := lookups()
			for _, entry := range entries {
				name := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(entry.Path, "/"), ".wsp"), "/", ".")
				if !lookup(name) || lookup(name+".absent") {
					errs <- name
					return
				}
			}
			if !lookup("overlay.new") || lookup("after.freeze") {
				errs <- "overlay"
			}
		}()
	}
	wg.Wait()
	close(errs)
	for name := range errs {
		t.Fatal("concurrent lookup misclassified", name)
	}
}
