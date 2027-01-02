package carbonserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-whisper"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func watchListenerLog(l *CarbonserverListener, message string) <-chan struct{} {
	updates := make(chan struct{}, 1)
	l.logger = l.logger.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		events := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(io.Discard), zap.InfoLevel)
		return zapcore.NewTee(core, zapcore.RegisterHooks(events, func(entry zapcore.Entry) error {
			if entry.Message == message {
				select {
				case updates <- struct{}{}:
				default:
				}
			}
			return nil
		}))
	}))
	return updates
}

func waitListenerEvent(t *testing.T, event <-chan struct{}) {
	t.Helper()
	select {
	case <-event:
	case <-time.After(5 * time.Second):
		t.Fatal("listener event did not arrive")
	}
}

// scanLog keeps the fields of each "file list updated" record.
type scanLog struct {
	mu      sync.Mutex
	updates []map[string]any
	ranges  []map[string]any
}

func (l *scanLog) Write(p []byte) (int, error) {
	var record map[string]any
	if json.Unmarshal(p, &record) == nil {
		l.mu.Lock()
		switch record["msg"] {
		case "file list updated":
			l.updates = append(l.updates, record)
		case "scan range":
			l.ranges = append(l.ranges, record)
		}
		l.mu.Unlock()
	}
	return len(p), nil
}

func (*scanLog) Sync() error { return nil }

func (l *scanLog) last(t *testing.T) map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.updates) == 0 {
		t.Fatal("no file list update logged")
	}
	return l.updates[len(l.updates)-1]
}

func newScanTestListener(root, cache string, workers int) (*CarbonserverListener, *scanLog) {
	l := NewCarbonserverListener(nil)
	log := &scanLog{}
	l.logger = zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), log, zap.InfoLevel))
	l.SetWhisperData(root)
	l.SetTrieIndex(true)
	l.SetConcurrentIndex(true)
	l.SetFileListCache(cache)
	l.SetFileListCacheVersion(int(FLCVersion2))
	l.SetScanWorkers(workers)
	l.SetEstimateSize(func(metric string) (int64, int64, int64) { return 1, 2, int64(len(metric)) })
	l.SetRealtimeIndex(64)
	return l, log
}

func writeScanFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, make([]byte, size), 0o644); err != nil {
		t.Fatal(err)
	}
}

const (
	scanCachedMetric  = "ns00/hot/m00.wsp"
	scanQueuedMetric  = "ns00.hot.m01"
	scanSymlinkTarget = "ns06/steady.wsp"
)

// writeScanTree puts enough metrics in the hot directories for ranges to
// start between siblings. The sparse branches exercise distinct walk cases.
func writeScanTree(t *testing.T, root string) {
	t.Helper()
	write := func(rel string, size int) { writeScanFile(t, filepath.Join(root, rel), size) }
	for i := range 8 {
		write(fmt.Sprintf("ns00/hot/m%02d.wsp", i), 100+i)
		write(fmt.Sprintf("ns05/hot/m%02d.wsp", i), 200+i)
	}
	for _, rel := range []string{
		"ns00/gone/value.wsp", "ns01/deep/a/b/c/d/e/f/value.wsp", "ns02/steady.wsp",
		"ns03/.hidden.wsp", "ns03/steady.wsp", "ns04/steady.wsp",
		scanSymlinkTarget, "ns07/removed/subtree/value.wsp", "ns08/steady.wsp",
		"ns09/side.ooo/inner.wsp", "ns10/steady.wsp", "ns11/gone.wsp", "dir.wsp/inner.wsp",
	} {
		write(rel, 9)
	}
	for _, rel := range []string{
		"ns00/hot/m00.wsp.lock", "ns00/hot/m01.wsp.lock", "ns00/hot/m07.wsp.lock",
		"ns02/orphan.wsp.lock", "ns04/steady.wsp.lock", "ns05/hot/m03.wsp.lock",
		"ns08/lockonly/a.wsp.lock", "ns08/lockonly/deeper/b.wsp.lock", "ns11/gone.wsp.lock",
	} {
		write(rel, 0)
	}
	write("ns02/orphan.wsp.ooo", 4096)
	write("ns09/plain.ooo", 77)
	write("ns02/notes.txt", 7)
	write(".go-carbon-migration-source", 33)
	long := "ns01/" + strings.Repeat("x", 250) + ".wsp"
	write(long, 10)
	for _, rel := range []string{scanCachedMetric, long} {
		writeScanFile(t, whisper.OutOfOrderSidecarPath(filepath.Join(root, rel)), 3000)
	}
	for _, dir := range []string{"empty", "ns04/empty/deeper", "ns10/e1/e2/e3"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(root, scanCachedMetric), filepath.Join(root, "ns05", "link.wsp")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, filepath.Dir(scanSymlinkTarget)), filepath.Join(root, "ns05", "linkdir")); err != nil {
		t.Fatal(err)
	}
}

// mutateScanTree changes listings and resizes existing files between scans.
func mutateScanTree(t *testing.T, root string) {
	t.Helper()
	for _, rel := range []string{"ns00/new0/n000.wsp", "ns12/new/n001.wsp", "ns10/e1/e2/e3/new.wsp"} {
		writeScanFile(t, filepath.Join(root, rel), 321)
	}
	writeScanFile(t, filepath.Join(root, "ns08", "lockonly", "deeper", "c.wsp.lock"), 0)
	for _, rel := range []string{"ns00/gone/value.wsp", "ns11/gone.wsp"} {
		if err := os.Remove(filepath.Join(root, rel)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(filepath.Join(root, "ns07")); err != nil {
		t.Fatal(err)
	}
	writeScanFile(t, whisper.OutOfOrderSidecarPath(filepath.Join(root, scanSymlinkTarget)), 1234)
	// These resizes leave the directory ctimes alone. Replayed listings
	// still have to stat each file to see the new sizes.
	if err := os.Truncate(whisper.OutOfOrderSidecarPath(filepath.Join(root, scanCachedMetric)), 50000); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(root, "ns05/hot/m06.wsp"), 12345); err != nil {
		t.Fatal(err)
	}
}

// linkGeneration hardlinks a saved generation into dir, keeping the file
// identities the snapshot manifest checks.
func linkGeneration(t *testing.T, cache, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(cache))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.Link(filepath.Join(filepath.Dir(cache), e.Name()), filepath.Join(dir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, filepath.Base(cache))
}

func readScanCache(t *testing.T, path string) []FLCEntry {
	t.Helper()
	flc, err := NewFileListCache(path, FLCVersion2, 'r')
	if err != nil {
		t.Fatal(err)
	}
	defer flc.Close()
	var entries []FLCEntry
	for {
		entry, err := flc.Read()
		if errors.Is(err, io.EOF) {
			return entries
		}
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, *entry)
	}
}

func readScanSnapshot(t *testing.T, cache, root string) []FLCEntry {
	t.Helper()
	snapshot, err := openIndexSnapshot(cache, root)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.close()
	var entries []FLCEntry
	it, err := snapshot.index.Iterator(nil, nil)
	for err == nil {
		key, row := it.Current()
		values, getErr := snapshot.metadata.get(row)
		if getErr != nil || row != uint64(len(entries)) {
			t.Fatalf("row %d of %q: %v", row, key, getErr)
		}
		entries = append(entries, FLCEntry{strings.ReplaceAll(string(key), "\x00", "/"), values[0], values[1], values[2], values[3]})
		err = it.Next()
	}
	return entries
}

// compareScanEntries requires identical entries except for the first-seen time
// of metrics created after the base generation, which each scan stamps itself.
func compareScanEntries(t *testing.T, what string, got, want []FLCEntry, base map[string]int64, from, to int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d entries, want %d", what, len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if _, existed := base[w.Path]; !existed && g.FirstSeenAt >= from && g.FirstSeenAt <= to && w.FirstSeenAt >= from && w.FirstSeenAt <= to {
			g.FirstSeenAt = w.FirstSeenAt
		}
		if g != w {
			t.Fatalf("%s entry %d: got %+v, want %+v", what, i, g, w)
		}
	}
}

// ageScanGeneration rewrites a saved generation with past first-seen times
// and returns them by path.
func ageScanGeneration(t *testing.T, cache, root string) map[string]int64 {
	t.Helper()
	entries := readScanCache(t, cache)
	writer, err := NewFileListCache(cache, FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	aged := make(map[string]int64, len(entries))
	for i := range entries {
		entries[i].FirstSeenAt = int64(1000 + i)
		aged[entries[i].Path] = entries[i].FirstSeenAt
		if err := writer.Write(&entries[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := buildSnapshotFromCache(cache, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.close(); err != nil {
		t.Fatal(err)
	}
	return aged
}

var scanComparisonTemplate struct {
	sync.Once
	root, baseCache, replayCache string
	baseEntries                  map[string]int64
}

// scanComparisonFixture shares the changed tree and both starting generations.
// The parity test starts without a directory catalogue, while the replay test
// starts with a catalogue of the tree before mutation. Scans write private
// generations after loading the read-only fixtures.
func scanComparisonFixture(t *testing.T) (root, baseCache, replayCache string, entries map[string]int64) {
	t.Helper()
	scanComparisonTemplate.Do(func() {
		root := filepath.Join(fixtureDirectory, "scan-comparison-root")
		baseDir := filepath.Join(fixtureDirectory, "scan-comparison-base")
		replayDir := filepath.Join(fixtureDirectory, "scan-comparison-replay")
		for _, dir := range []string{root, baseDir, replayDir} {
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		writeScanTree(t, root)
		baseCache := filepath.Join(baseDir, "flc.bin")
		base, baseLog := newScanTestListener(root, baseCache, 1)
		defer base.Stop()
		base.updateFileList(root, nil, nil)
		// Distinct past first-seen times show which values each scan keeps.
		entries := ageScanGeneration(t, baseCache, root)
		// Give older directory timestamps time to settle before the real scan.
		time.Sleep(20 * time.Millisecond)
		replayCache := filepath.Join(replayDir, filepath.Base(baseCache))
		replay, replayLog := loadParallelScanFixture(t, root, baseCache, baseLog.last(t))
		defer replay.Stop()
		replay.SetFileListCache(replayCache)
		replay.updateFileList(root, nil, nil)
		if scanLogField(t, replayLog, "scan_replayed_dirs") != 0 {
			t.Fatal("replayed without a previous catalogue")
		}
		manifest, err := readIndexSnapshotManifest(snapshotManifestPath(replayCache))
		if err != nil || manifest.Dirs == nil || manifest.ScanStarted == 0 {
			t.Fatalf("generation without catalogue: %+v %v", manifest, err)
		}
		time.Sleep(20 * time.Millisecond)
		mutateScanTree(t, root)
		scanComparisonTemplate.root, scanComparisonTemplate.baseCache = root, baseCache
		scanComparisonTemplate.replayCache, scanComparisonTemplate.baseEntries = replayCache, entries
	})
	if scanComparisonTemplate.root == "" {
		t.Fatal("scan comparison fixture initialization failed")
	}
	return scanComparisonTemplate.root, scanComparisonTemplate.baseCache, scanComparisonTemplate.replayCache, scanComparisonTemplate.baseEntries
}

func TestParallelScanMatchesSequential(t *testing.T) {
	if testing.Short() {
		t.Skip("real filesystem generations for the serial and parallel scans")
	}
	t.Parallel()
	root, baseCache, _, baseEntries := scanComparisonFixture(t)

	type result struct {
		l      *CarbonserverListener
		fields map[string]any
		cached map[string]struct{}
		flc    []FLCEntry
		rows   []FLCEntry
		names  []string
	}
	scan := func(t *testing.T, workers int) result {
		t.Helper()
		cache := filepath.Join(t.TempDir(), filepath.Base(baseCache))
		l, log := newScanTestListener(root, baseCache, workers)
		t.Cleanup(func() { _ = l.Stop() })
		if !l.updateFileListWithCache(root, nil, nil, true) {
			t.Fatal("saved generation not loaded")
		}
		l.SetFileListCache(cache)
		// Names reported by the cache scan, found on disk or not yet written.
		cached := map[string]struct{}{"/" + scanCachedMetric: {}, "/ns00/pending/metric.wsp": {}}
		l.newMetricsQueue.Add("ns00.realtime.only")
		l.newMetricsQueue.Add(scanQueuedMetric)
		// A metric the realtime index saw before its file appeared.
		if _, err := l.CurrentFileIndex().trieIdx.insert("/ns00/new0/n000.wsp", 0, 0, 0, 12345); err != nil {
			t.Fatal(err)
		}
		l.updateFileList(root, cached, nil)
		names := l.CurrentFileIndex().trieIdx.allMetrics('.')
		slices.Sort(names)
		if slices.Contains(names, ".go-carbon-migration-source") {
			t.Fatal("source identity file was indexed as a metric")
		}
		return result{l: l, fields: log.last(t), cached: cached, flc: readScanCache(t, cache), rows: readScanSnapshot(t, cache, root), names: names}
	}
	from := time.Now().Unix()
	seq := scan(t, 1)
	if _, ok := seq.fields["scan_workers"]; ok {
		t.Fatal("sequential scan used workers")
	}
	for _, workers := range []int{2, 3, 8} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			// Each scan publishes its own generation from the same
			// read-only source tree and baseline.
			t.Parallel()
			par := scan(t, workers)
			to := time.Now().Unix()
			if fields := par.fields; fields["scan_workers"] != float64(workers) || fields["scan_ranges"].(float64) < 2 {
				t.Fatalf("parallel scan not used: %v", fields)
			}
			for _, field := range []string{"Files", "metrics_known", "index_type"} {
				if g, w := par.fields[field], seq.fields[field]; g != w {
					t.Fatalf("%s: parallel %v, sequential %v", field, g, w)
				}
			}
			compareScanEntries(t, "file list cache", par.flc, seq.flc, baseEntries, from, to)
			compareScanEntries(t, "snapshot", par.rows, seq.rows, baseEntries, from, to)
			if g, w := par.l.metrics, seq.l.metrics; g.OOOFiles != w.OOOFiles || g.OOOPhysicalBytes != w.OOOPhysicalBytes || g.LockFiles != w.LockFiles || g.MetricsKnown != w.MetricsKnown {
				t.Fatalf("gauges: parallel %d/%d/%d/%d, sequential %d/%d/%d/%d", g.OOOFiles, g.OOOPhysicalBytes, g.LockFiles, g.MetricsKnown, w.OOOFiles, w.OOOPhysicalBytes, w.LockFiles, w.MetricsKnown)
			}
			if !maps(par.cached, seq.cached) {
				t.Fatalf("cache-scan names: parallel %v, sequential %v", par.cached, seq.cached)
			}
			if !slices.Equal(par.names, seq.names) {
				t.Fatalf("indexed metrics differ: parallel %d, sequential %d", len(par.names), len(seq.names))
			}
			for _, name := range []string{"ns00.realtime.only", "ns00.pending.metric"} {
				if par.l.MetricExists(name) != seq.l.MetricExists(name) {
					t.Fatalf("%s: overlay differs", name)
				}
			}
		})
	}
}

func maps(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

var scanFixtureTemplate struct {
	sync.Once
	root, cache string
	initial     map[string]any
}

func seedParallelScanGeneration(t *testing.T, root, cache string) map[string]any {
	t.Helper()
	l, log := newScanTestListener(root, cache, 4)
	defer l.Stop()
	l.updateFileList(root, nil, nil)
	// Bootstrap from the first file list without walking and rewriting it.
	// This generation has no directory catalogue, so later scans list the tree.
	snapshot, err := buildSnapshotFromCache(cache, root, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.close(); err != nil {
		t.Fatal(err)
	}
	return log.last(t)
}

func parallelScanTemplate(t *testing.T) (root, cache string, initial map[string]any) {
	t.Helper()
	scanFixtureTemplate.Do(func() {
		root := filepath.Join(fixtureDirectory, "scan-root")
		cache := filepath.Join(fixtureDirectory, "scan-cache", "flc.bin")
		for _, dir := range []string{root, filepath.Dir(cache)} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		// With three coarse ranges there are enough rows left in each range
		// to donate work, and range starts can fall inside a deep directory.
		for ns := range 3 {
			for metric := range 6 {
				writeScanFile(t, filepath.Join(root, fmt.Sprintf("ns%d", ns), "a", "b", "c", fmt.Sprintf("m%02d.wsp", metric)), metric+1)
			}
		}
		scanFixtureTemplate.initial = seedParallelScanGeneration(t, root, cache)
		scanFixtureTemplate.root, scanFixtureTemplate.cache = root, cache
	})
	if scanFixtureTemplate.cache == "" {
		t.Fatal("scan fixture initialization failed")
	}
	return scanFixtureTemplate.root, scanFixtureTemplate.cache, scanFixtureTemplate.initial
}

func parallelScanFixture(t *testing.T) (root, cache string, l *CarbonserverListener, log *scanLog) {
	t.Helper()
	root, template, initial := parallelScanTemplate(t)
	cache = linkGeneration(t, template, t.TempDir())
	l, log = loadParallelScanFixture(t, root, cache, initial)
	return root, cache, l, log
}

func loadParallelScanFixture(t *testing.T, root, cache string, initial map[string]any) (*CarbonserverListener, *scanLog) {
	t.Helper()
	l, log := newScanTestListener(root, cache, 4)
	log.updates = append(log.updates, initial)
	if !l.updateFileListWithCache(root, nil, nil, true) {
		t.Fatal("saved scan fixture was not loaded")
	}
	return l, log
}

func generationFiles(t *testing.T, cache string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(cache))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(filepath.Dir(cache), e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[e.Name()] = data
	}
	return files
}

func assertGenerationUnchanged(t *testing.T, cache string, before map[string][]byte) {
	t.Helper()
	after := generationFiles(t, cache)
	if len(after) != len(before) {
		t.Fatalf("generation files changed: %d -> %d", len(before), len(after))
	}
	for name, data := range before {
		if !bytes.Equal(after[name], data) {
			t.Fatalf("%s changed", name)
		}
	}
}

func TestParallelScanCancelKeepsGeneration(t *testing.T) {
	t.Parallel()
	root, cache, l, _ := parallelScanFixture(t)
	before := generationFiles(t, cache)
	close(l.exitChan)
	if l.updateFileList(root, nil, nil) {
		t.Fatal("cancelled scan reported a cache load")
	}
	assertGenerationUnchanged(t, cache, before)
}

func TestParallelScanFailureKeepsGeneration(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("permission checks do not apply to root")
	}
	root := t.TempDir()
	cache := filepath.Join(t.TempDir(), "flc.bin")
	visible := filepath.Join(root, "visible.wsp")
	writeScanFile(t, visible, 1)
	locked := filepath.Join(root, "ns05")
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(visible, filepath.Join(locked, "link.wsp")); err != nil {
		t.Fatal(err)
	}
	initial := seedParallelScanGeneration(t, root, cache)
	l, log := loadParallelScanFixture(t, root, cache, initial)
	t.Cleanup(func() { _ = l.Stop() })
	before := generationFiles(t, cache)
	snapshot := l.CurrentFileIndex().trieIdx.snapshot
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(locked, 0o755)
	l.updateFileList(root, nil, nil)
	if log.last(t)["scan_workers"] != float64(4) {
		t.Fatal("parallel scan not used")
	}
	assertGenerationUnchanged(t, cache, before)
	if l.CurrentFileIndex().trieIdx.snapshot != snapshot {
		t.Fatal("incomplete scan replaced the snapshot")
	}
	if !l.MetricExists("ns05.link") {
		t.Fatal("incomplete scan dropped unreadable metrics")
	}
}

// Splitting a running range must cover every entry exactly once. A single
// planned range forces all parallelism to come from splits; the default plan
// with many workers splits ranges while they still descend to a deep start.
func TestParallelScanSplitsRunningRanges(t *testing.T) {
	// Run serially with respect to other top-level tests while the scan hooks
	// are installed. The subtests still scan their own generations in parallel.
	root, template, initial := parallelScanTemplate(t)
	want := readScanCache(t, template)
	previousMinRows, previousPlan := scanMinSplitRows, scanPlanOverride
	t.Cleanup(func() { scanMinSplitRows, scanPlanOverride = previousMinRows, previousPlan })
	scanMinSplitRows = 2
	// Each case loads the immutable starting generation into its own listener.
	// All plans are registered before the parallel scans can begin.
	plans := make(map[*indexSnapshot][]snapshotMetricRange)
	scanPlanOverride = func(s *indexSnapshot, workers int) []snapshotMetricRange {
		if plan := plans[s]; plan != nil {
			return plan
		}
		return s.scanRanges(workers)
	}
	for _, tc := range []struct {
		workers int
		name    string
		full    bool
	}{
		{2, "single", false}, {2, "coarse", true},
		{9, "single", true}, {9, "coarse", false},
		{16, "single", true}, {16, "coarse", false},
	} {
		if tc.full && testing.Short() {
			continue
		}
		workers, name := tc.workers, tc.name
		t.Run(fmt.Sprintf("workers=%d/%s", workers, name), func(t *testing.T) {
			cache := filepath.Join(t.TempDir(), filepath.Base(template))
			l, log := loadParallelScanFixture(t, root, template, initial)
			t.Cleanup(func() { _ = l.Stop() })
			l.SetFileListCache(cache)
			l.SetScanWorkers(workers)
			previous := l.CurrentFileIndex().trieIdx.snapshot
			planned := []snapshotMetricRange{{[]byte{0}, scanEnd, 0, previous.index.Len()}}
			if name == "coarse" {
				planned = previous.scanRangesInto(3, 3)
				if len(planned) < 2 {
					t.Fatal("fixture did not produce multiple coarse ranges")
				}
			}
			plans[previous] = planned
			t.Parallel()
			originalEstimate := l.estimateSize
			defer l.SetEstimateSize(originalEstimate)
			synctest.Test(t, func(t *testing.T) {
				exit := l.exitChan
				l.exitChan = make(chan struct{})
				defer func() { l.exitChan = exit }()
				last := planned[len(planned)-1]
				held := make(map[string]bool)
				for _, entry := range want {
					if !strings.HasSuffix(entry.Path, ".wsp") {
						continue
					}
					key, err := encodeSnapshotPath(nil, entry.Path)
					if err != nil {
						t.Fatal(err)
					}
					if bytes.Compare(key, last.start) >= 0 && bytes.Compare(key, last.end) < 0 {
						held[scanMetricName([]byte(entry.Path))] = true
					}
				}
				entered, release, done := make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
				l.SetEstimateSize(func(metric string) (int64, int64, int64) {
					if held[metric] {
						select {
						case entered <- struct{}{}:
						default:
						}
						<-release
					}
					return originalEstimate(metric)
				})
				go func() { l.updateFileList(root, nil, nil); close(done) }()
				select {
				case <-entered:
				case <-done:
					t.Fatal("scan did not enter the held range")
				}
				// Let the other workers finish and request a split before the
				// held range resumes. Fast scans cannot outrun the idle worker.
				synctest.Wait()
				close(release)
				<-done
			})
			fields := log.last(t)
			if fields["scan_workers"] != float64(workers) || fields["scan_splits"].(float64) == 0 {
				t.Fatalf("running ranges were not split: %v", fields)
			}
			if g, w := fields["Files"], log.updates[0]["Files"]; g != w {
				t.Fatalf("%v files, want %v", g, w)
			}
			if l.CurrentFileIndex().trieIdx.snapshot == previous {
				t.Fatal("no new generation published")
			}
			got := readScanCache(t, cache)
			if len(got) != len(want) {
				t.Fatalf("%d entries, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i].Path != want[i].Path || got[i].LogicalSize != want[i].LogicalSize {
					t.Fatalf("entry %d is %+v, want %+v", i, got[i], want[i])
				}
			}
		})
	}
}

func scanLogField(t *testing.T, log *scanLog, field string) float64 {
	t.Helper()
	v, ok := log.last(t)[field].(float64)
	if !ok {
		t.Fatalf("scan log has no %s: %v", field, log.last(t))
	}
	return v
}

// spec: In the unchanged-tree fixture, the 4-worker index scan lists at most 1 directory per work range.
func TestPerfParallelScanReplaysUnchangedDirectories(t *testing.T) {
	if testing.Short() {
		t.Skip("requires multiple filesystem generations with real directory timestamps")
	}
	root, _, baseCache, baseEntries := scanComparisonFixture(t)
	previousMargin, previousPlan := scanReplayMargin, scanPlanOverride
	t.Cleanup(func() { scanReplayMargin, scanPlanOverride = previousMargin, previousPlan })
	scanReplayMargin = 0
	// Give the workers more ranges than workers, with some starts inside a
	// directory. The parity test exercises the default planning policy.
	scanPlanOverride = func(s *indexSnapshot, workers int) []snapshotMetricRange {
		return s.scanRangesInto(workers+2, workers+2)
	}

	from := time.Now().Unix()
	type result struct {
		cache string
		l     *CarbonserverListener
		log   *scanLog
	}
	var results [2]*result
	defer func() {
		for _, result := range results {
			if result != nil {
				_ = result.l.Stop()
			}
		}
	}()
	directories := [2]string{t.TempDir(), t.TempDir()}
	if !t.Run("scans", func(t *testing.T) {
		for i, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
				t.Parallel()
				cache := filepath.Join(directories[i], filepath.Base(baseCache))
				l, log := newScanTestListener(root, baseCache, workers)
				results[i] = &result{cache, l, log}
				if !l.updateFileListWithCache(root, nil, nil, true) {
					t.Fatal("saved generation not loaded")
				}
				l.SetFileListCache(cache)
				l.updateFileList(root, nil, nil)
			})
		}
	}) {
		return
	}
	to := time.Now().Unix()
	seq, par := results[0], results[1]
	replayed, listed := scanLogField(t, par.log, "scan_replayed_dirs"), scanLogField(t, par.log, "scan_listed_dirs")
	t.Logf("changed tree: replayed %v, listed %v, lock files %d, ooo %d", replayed, listed, par.l.metrics.LockFiles, par.l.metrics.OOOFiles)
	if ranges := scanLogField(t, par.log, "scan_ranges"); ranges <= 4 {
		t.Fatalf("only %v ranges for four scan workers", ranges)
	}
	if replayed == 0 || listed >= replayed {
		t.Fatalf("unchanged directories were listed: replayed %v, listed %v", replayed, listed)
	}
	for _, field := range []string{"Files", "metrics_known"} {
		if g, w := par.log.last(t)[field], seq.log.last(t)[field]; g != w {
			t.Fatalf("%s: replaying scan %v, sequential %v", field, g, w)
		}
	}
	compareScanEntries(t, "file list cache", readScanCache(t, par.cache), readScanCache(t, seq.cache), baseEntries, from, to)
	compareScanEntries(t, "snapshot", readScanSnapshot(t, par.cache, root), readScanSnapshot(t, seq.cache, root), baseEntries, from, to)
	if g, w := par.l.metrics, seq.l.metrics; g.OOOFiles != w.OOOFiles || g.OOOPhysicalBytes != w.OOOPhysicalBytes || g.LockFiles != w.LockFiles || g.MetricsKnown != w.MetricsKnown {
		t.Fatalf("gauges: replaying %d/%d/%d/%d, sequential %d/%d/%d/%d", g.OOOFiles, g.OOOPhysicalBytes, g.LockFiles, g.MetricsKnown, w.OOOFiles, w.OOOPhysicalBytes, w.LockFiles, w.MetricsKnown)
	}

	// Nothing changed since: the next scan replays all but the root listings
	// each range opens, and writes the same generation.
	time.Sleep(20 * time.Millisecond)
	before := readScanCache(t, par.cache)
	beforeLocks := par.l.metrics.LockFiles
	par.l.updateFileList(root, nil, nil)
	t.Logf("unchanged tree: replayed %v, listed %v, ranges %v", scanLogField(t, par.log, "scan_replayed_dirs"), scanLogField(t, par.log, "scan_listed_dirs"), scanLogField(t, par.log, "scan_ranges"))
	if listed := scanLogField(t, par.log, "scan_listed_dirs"); listed > scanLogField(t, par.log, "scan_ranges") {
		t.Fatalf("unchanged tree listed %v directories in %v ranges", listed, scanLogField(t, par.log, "scan_ranges"))
	}
	if got := readScanCache(t, par.cache); !slices.Equal(got, before) {
		t.Fatalf("unchanged tree: %d entries, previously %d", len(got), len(before))
	}
	if par.l.metrics.LockFiles != beforeLocks {
		t.Fatalf("lock files %d, previously %d", par.l.metrics.LockFiles, beforeLocks)
	}
}

// A clock stepped back, or a recent previous scan within the margin, lists
// every directory.
func TestParallelScanReplayCutoff(t *testing.T) {
	t.Parallel()
	snapshot := &indexSnapshot{dirs: &fstCursor{}}
	now := time.Now()
	snapshot.manifest.ScanStarted = now.Add(-time.Hour).UnixNano()
	if got := replayCutoff(snapshot, now); got != snapshot.manifest.ScanStarted-scanReplayMargin.Nanoseconds() {
		t.Fatalf("cutoff %d", got)
	}
	snapshot.manifest.ScanStarted = now.Add(time.Second).UnixNano()
	if replayCutoff(snapshot, now) != 0 {
		t.Fatal("replay after the clock went back")
	}
	snapshot.dirs = nil
	snapshot.manifest.ScanStarted = now.Add(-time.Hour).UnixNano()
	if replayCutoff(snapshot, now) != 0 {
		t.Fatal("replay without a catalogue")
	}
}

func TestScanNamesKeepEarlierNames(t *testing.T) {
	t.Parallel()
	var names scanNames
	for round := range 3 {
		names.reset()
		var got, want []string
		for i := range 20000 {
			name := []byte(fmt.Sprintf("r%d-name-%05d%s", round, i, strings.Repeat("x", i%300)))
			got = append(got, names.add(name))
			want = append(want, string(name))
		}
		got = append(got, names.add(bytes.Repeat([]byte("y"), 100<<10)))
		want = append(want, strings.Repeat("y", 100<<10))
		if !slices.Equal(got, want) {
			t.Fatalf("round %d: names changed after later additions", round)
		}
	}
}
