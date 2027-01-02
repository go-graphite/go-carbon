package carbonserver

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/helper"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/v2daemon"
	"github.com/go-graphite/go-carbon/points"
	"go.uber.org/zap"
)

// spec: Privately building the 256-metric shared-directory trie takes at most 5 heap allocations per metric.
func TestPerfBulkTrieBudget(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetTrieIndex(true)
	paths := make(map[string]struct{}, 256)
	for index := range 256 {
		paths[fmt.Sprintf("/common/deep/prefix/metric-%03d.wsp", index)] = struct{}{}
	}
	allocs := testing.AllocsPerRun(5, func() {
		update := newFileListUpdate(listener, paths)
		if count := update.trieIdx.getFileCount(); count != 256 || len(update.files) != 0 {
			t.Fatalf("private index contains %d names and retains %d staged paths", count, len(update.files))
		}
	})
	if allocs > 5*256 {
		t.Fatalf("allocated %.2f objects per metric, want at most 5", allocs/256)
	}
}

// spec: The initial Whisper walk inserts 1 file into the private trie and stages 0 paths.
func TestPerfInlineScanInsert(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "metric.wsp"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	listener := NewCarbonserverListener(nil)
	listener.SetWhisperData(root)
	listener.SetTrieIndex(true)
	listener.SetScanWorkers(1)
	update := newFileListUpdate(listener, nil)
	if !update.scanFiles(root, nil) || update.trieIdx.getFileCount() != 1 || len(update.files) != 0 {
		t.Fatalf("initial scan indexed %d files and staged %d paths", update.trieIdx.getFileCount(), len(update.files))
	}
}

// spec: The second private trie insertion under a shared 3-component directory resumes below that prefix.
func TestPerfBulkPrefixReuse(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	index.builder = &trieBulkBuilder{}
	if _, err := index.insertMutable("/common/deep/parent/first.wsp", 0, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	const prefix = "common/deep/parent/"
	start, node := bulkDirectoryStart(index, prefix+"second.wsp")
	if start != len(prefix) || node == index.root || node.childrens == emptyTrieNodes {
		t.Fatalf("second insertion starts at byte %d, want %d with a private child header", start, len(prefix))
	}
}

// spec: Counting 1 file in the private startup trie takes 0 post-build node walks.
func TestPerfBulkTrieStats(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetTrieIndex(true)
	update := newFileListUpdate(listener, map[string]struct{}{"/metric.wsp": {}})
	index := update.trieIdx
	index.root = nil
	update.addTrieStats(&fileIndex{trieIdx: index})
	if got := listener.metrics.TrieFiles; got != 1 {
		t.Fatalf("private builder reported %d files, want 1", got)
	}
}

// spec: Two identical fresh native renders in one storage second use 1 cached result.
func TestPerfNativeReadReuse(t *testing.T) {
	const now = nativeServingFixtureTime
	root, _, metrics := nativeServingSeed.copy(t, now, "fixture.mixed.native")
	owner, reader, err := v2daemon.OpenServing(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, owner.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetQueryCacheEnabled(true)
	listener.SetQueryCacheSizeMB(1)
	listener.initializeCaches()
	listener.SetNativeGraphiteReader(reader)
	t.Cleanup(func() { requireNativeRead(t, reader.Close()) })
	listener.nativeArchive.now = func() time.Time { return time.Unix(now, 0) }
	name := metrics[0].name
	request := map[timeRange][]target{{now - 8, now - 2}: {{Name: name, PathExpression: name}}}
	var prior []byte
	for attempt := range 2 {
		result, hit, err := listener.fetchWithCache(t.Context(), zap.NewNop(), protoV2Format, request, &traceLogEntries{})
		if err != nil || hit != (attempt == 1) || result.metricsFetched != 1 || (hit && !bytes.Equal(result.data, prior)) {
			t.Fatalf("attempt %d: hit=%t series=%d err=%v", attempt, hit, result.metricsFetched, err)
		}
		prior = result.data
	}
}

// spec: Two native finds against an empty classic trie reuse 1 expanded glob result.
func TestPerfNativeFindReuse(t *testing.T) {
	root, _, metrics := nativeServingSeed.copy(t, nativeServingFixtureTime, "fixture.mixed.native")
	owner, reader, err := v2daemon.OpenServing(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, owner.Close()) })
	t.Cleanup(func() { requireNativeRead(t, reader.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetNativeGraphiteReader(reader)
	listener.SetTrieIndex(true)
	listener.UpdateFileIndex(&fileIndex{trieIdx: newTrie(".wsp", 0, nil)})
	listener.SetGlobCacheEnabled(true)
	listener.SetGlobCacheSizeMB(1)
	pattern := []string{metrics[0].name}
	first, err := listener.getNativeFindGlobs(t.Context(), zap.NewNop(), pattern)
	if err != nil || len(first) != 1 || len(first[0].Files) != 1 {
		t.Fatalf("native find=%+v, err=%v", first, err)
	}
	second, err := listener.getNativeFindGlobs(t.Context(), zap.NewNop(), pattern)
	if err != nil || len(second) != 1 || &first[0] != &second[0] {
		t.Fatalf("native find did not reuse its expansion: result=%+v err=%v", second, err)
	}
}

// spec: With real-time indexing enabled, 2 notifications for one metric occupy 1 pending slot.
func TestPerfRealtimeQueue(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	queue := listener.SetRealtimeIndex(1)
	if queue == nil || queue != listener.newMetricsQueue {
		t.Fatal("real-time updates do not share the listener queue")
	}
	queue.Add("new.metric")
	queue.Add("new.metric")
	if got := queue.Len(); got != 1 {
		t.Fatalf("retained %d pending names, want 1", got)
	}
}

// spec: A cache-resident admission or a throughput denial performs 0 directory lookups.
func TestPerfQuotaEarlyReturn(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	if _, err := index.applyQuotas(time.Hour, &Quota{Pattern: "/", Throughput: 1, DroppingPolicy: QDPNew}); err != nil {
		t.Fatal(err)
	}
	index.root = nil
	point := points.OnePoint("path.to.metric", 1, 1)
	if index.throttle(point, true) || !index.throttle(point, false) {
		t.Fatal("cached point was rejected or a throughput-denied point reached usage admission")
	}
}

// spec: Unlimited throughput allows admission with 0 reads from the usage recorder.
func TestPerfUnlimitedQuotaRead(t *testing.T) {
	for _, limit := range []int64{0, math.MaxInt64} {
		var quota throughputUsagePerNamespace
		quota.quotaInfosv.Store(&throughputUsagePerNamespaceQuotaInfo{quota: &Quota{Throughput: limit}})
		if !quota.withinQuota(1, time.Minute) {
			t.Fatalf("unlimited throughput=%d rejected a point", limit)
		}
	}
}

// spec: A quota reloaded with throughput set to 0 removes its recorder and contributes 0 to throughput lookup depth.
func TestPerfDisabledThroughputTracking(t *testing.T) {
	_, index := routeListener(t)
	for _, limit := range []int64{1, 0} {
		quota := &Quota{Pattern: "a.b", Metrics: 1, Throughput: limit, DroppingPolicy: QDPNew}
		if _, err := index.applyQuotas(time.Hour, quota); err != nil {
			t.Fatal(err)
		}
		tracked := index.throughputs.load("a.b") != nil
		if tracked != (limit > 0) || index.throughputs.getDepth() != int(limit) {
			t.Fatalf("throughput limit %d: tracked=%t, depth=%d", limit, tracked, index.throughputs.getDepth())
		}
	}
}

// spec: Points rejected by an enforced child quota add 0 points to its parent counter.
func TestPerfDroppedThroughput(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	if _, err := index.insert("/child/metric.wsp", 0, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := index.applyQuotas(time.Hour, &Quota{Pattern: "/", Throughput: math.MaxInt64}, &Quota{Pattern: "child", Throughput: 1, DroppingPolicy: QDPNew}); err != nil {
		t.Fatal(err)
	}
	point := points.OnePoint("child.metric", 1, 1)
	if index.throughputThrottle(point) {
		t.Fatal("first point was rejected")
	}
	parent := index.throughputs.load("/").dpRecorder()
	before := parent.total()
	if before != 1 || !index.throughputThrottle(point) || parent.total() != before {
		t.Fatalf("parent accepted count moved from %d to %d on child denial", before, parent.total())
	}
}

// spec: Rotating throughput usage publishes 1 new recorder without resetting the retired recorder in place.
func TestPerfThroughputWindow(t *testing.T) {
	quota := newThroughputUsagePerNamespace(0, &Quota{Throughput: 1}, &QuotaUsage{})
	quota.increase(1, 0)
	first := quota.dpRecorder()
	resetAt := first.resetAt
	retired := quota.offset()
	current := quota.dpRecorder()
	if retired != first || current == first || first.total() != 1 || current.total() != 0 || !first.resetAt.Equal(resetAt) {
		t.Fatalf("throughput rotation: old=%p/%d new=%p/%d", first, first.total(), current, current.total())
	}
}

// spec: Unlimited throughput accounts for accepted points in their individual stripes without updating the shared usage counter.
func TestPerfThroughputStripes(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	if _, err := index.applyQuotas(time.Hour, &Quota{Pattern: "/", Throughput: math.MaxInt64}); err != nil {
		t.Fatal(err)
	}
	recorder := index.throughputs.load("/").dpRecorder()
	expected := make(map[uint64]int64)
	const count = 64
	for number := range count {
		name := fmt.Sprintf("ordinary.metric.%d", number)
		if index.throughputThrottle(points.OnePoint(name, 1, 1)) {
			t.Fatal("unlimited throughput rejected a point")
		}
		expected[helper.HashString(name)%uint64(len(recorder.stripes))]++
	}
	if len(expected) < 2 || recorder.dataPoints != 0 || recorder.total() != count {
		t.Fatalf("%d points map to %d stripes; shared usage=%d; recorded total=%d", count, len(expected), recorder.dataPoints, recorder.total())
	}
	for stripe := range recorder.stripes {
		if got, want := recorder.stripes[stripe].n.Load(), expected[uint64(stripe)]; got != want {
			t.Fatalf("stripe %d records %d points, want %d", stripe, got, want)
		}
	}
}

// spec: Walking a 24-directory path for quota accounting allocates at most one directory scratch buffer.
func TestPerfQuotaDirectoryScratch(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	prefix := strings.Repeat("nested/", 24)
	if _, err := index.insert("/"+prefix+"known.wsp", 0, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	metric := points.OnePoint(strings.ReplaceAll(prefix, "/", ".")+"missing", 1, 1)
	var directories []*trieNode
	var missing bool
	if allocs := testing.AllocsPerRun(10, func() { directories, missing = index.metricDirs(metric) }); !raceDetector && allocs > 1 {
		t.Fatalf("24-directory quota walk made %g allocations, want at most 1", allocs)
	}
	if !missing || len(directories) != 25 {
		t.Fatalf("missing=%t, visited %d directories, want a miss under 24 directories plus the root", missing, len(directories))
	}
}

// spec: A derivative glob state occupies at most 64 bytes on 64-bit platforms without a per-byte transition table.
func TestPerfGlobStateCache(t *testing.T) {
	if size := reflect.TypeFor[gdstate]().Size(); size > 64 {
		t.Fatalf("glob state takes %d bytes, want at most 64", size)
	}
}

// spec: A compact trie node occupies at most 56 bytes on 64-bit platforms and shares its empty child header before insertion.
func TestPerfCompactTrieNode(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	first := index.makeNode([]byte("first"), emptyTrieNodes, 0)
	second := index.makeNode([]byte("second"), emptyTrieNodes, 0)
	if size := reflect.TypeFor[trieNode]().Size(); size > 56 || first.childrens != second.childrens || len(first.getChildrens()) != 0 {
		t.Fatalf("trie node takes %d bytes; shared empty header=%t", size, first.childrens == second.childrens)
	}
}

// spec: A trigram scan retains 0 per-file detail records when internal statistics are disabled.
func TestPerfTrigramDetails(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "metric.wsp")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	listener := NewCarbonserverListener(nil)
	listener.SetWhisperData(root)
	listener.SetTrigramIndex(true)
	update := newFileListUpdate(listener, nil)
	if !update.scanFiles(root, nil) || update.metricsKnown != 1 || len(update.details) != 0 {
		t.Fatalf("scan found %d metrics and retained %d detail records", update.metricsKnown, len(update.details))
	}
}

// spec: Starting with the trie disabled publishes 0 saved trie generations.
func TestPerfNoTrieNoWarmup(t *testing.T) {
	cache, root, _ := snapshotFixture(t)
	listener := unstartedOverlayListener(t, cache, root)
	listener.SetTrieIndex(false)
	listener.WarmupIndex()
	listener.WaitForWarmup()
	if listener.indexWarmupDone != nil || listener.CurrentFileIndex() != nil {
		t.Fatal("disabled trie started saved-index warmup")
	}
}

// spec: A saved index publishes 1 readable generation while the startup scan gate is still closed.
func TestPerfWarmSavedIndex(t *testing.T) {
	listener := quotaRecoveryListener(t, false)
	index := listener.CurrentFileIndex()
	if index == nil || index.trieIdx.snapshot == nil || !listener.MetricExists("pending.recovered") {
		t.Fatal("did not publish the snapshot and its pending names before releasing the scan gate")
	}
	if !listener.ShouldThrottleMetric(points.OnePoint("new.metric", 1, 1), false) {
		t.Fatal("initial saved generation omitted its quota usage")
	}
}

// spec: Opening a saved Whisper-root generation under the shared store needs 0 filesystem scans.
func TestPerfSavedWhisperRoot(t *testing.T) {
	cache, root, entries := snapshotFixture(t)
	listener := unstartedOverlayListener(t, cache, root)
	database, err := store.Open(t.TempDir(), store.Options{CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	listener.SetMetricStore(database)
	listener.SetLegacyWhisperDisabled(true)
	snapshot, err := listener.openSavedIndexSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.close()
	if snapshot.manifest.Records != uint64(len(entries)) {
		t.Fatalf("saved catalogue has %d rows, want %d", snapshot.manifest.Records, len(entries))
	}
}

// spec: Adding a verified checkpoint-only name takes 0 mapped membership probes.
func TestPerfCheckpointOnlyLookup(t *testing.T) {
	index := newTrie(".wsp", 0, nil)
	index.snapshot = &indexSnapshot{}
	if err := index.insertPendingMetric("pending.metric"); err != nil || index.mutableFileNode("pending.metric") == nil {
		t.Fatalf("checkpoint-only insertion failed: %v", err)
	}
}

// spec: Enumerating 256 mapped metrics into a preallocated result makes at most 80 heap allocations.
func TestPerfSnapshotListBudget(t *testing.T) {
	names := make([]string, 256)
	for index := range names {
		names[index] = fmt.Sprintf("namespace.service.metric%03d", index)
	}
	snapshot := namespaceHashesSnapshot(t, names)
	destination := make([]string, 0, len(names))
	allocs := testing.AllocsPerRun(5, func() {
		got := snapshot.appendMetricNames(destination, '.')
		if !slices.Equal(got, names) {
			t.Fatalf("listed %d metrics, want %d in order", len(got), len(names))
		}
	})
	if allocs > 80 {
		t.Fatalf("metric listing allocated %.0f objects, want at most 80", allocs)
	}
}

// spec: Bootstrapping mapped rows from an ordered version 2 catalogue leaves the source unchanged and needs 0 Whisper walks.
func TestPerfSavedCataloguePasses(t *testing.T) {
	cache, root, entries := snapshotFixture(t)
	before, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(snapshotManifestPath(cache)); err != nil {
		t.Fatal(err)
	}
	listener := unstartedOverlayListener(t, cache, root)
	listener.WarmupIndex()
	listener.WaitForWarmup()
	index := listener.CurrentFileIndex()
	if index == nil || index.trieIdx.snapshot == nil || index.trieIdx.snapshot.manifest.Records != uint64(len(entries)) {
		t.Fatal("did not bootstrap mapped rows from catalogue-only names")
	}
	after, err := os.ReadFile(cache)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("catalogue was changed during bootstrap: %v", err)
	}
}

// spec: Quota refresh for 64 unconfigured overlay namespaces retains 1 usage total and 1 read total.
func TestPerfOverlayQuotaTotals(t *testing.T) {
	index, _ := snapshotTrieFixture(t)
	for metric := range 64 {
		name := fmt.Sprintf("/overlay-%02d/metric.wsp", metric)
		if _, err := index.insert(name, 1, 1, 1, 0); err != nil {
			t.Fatal(err)
		}
	}
	usage, reads, directories := index.overlayUsage()
	if len(usage) != 1 || len(reads) != 1 || usage["/"].Metrics != 64 || directories != 64 {
		t.Fatalf("quota totals=%d, read totals=%d, metrics=%d, directories=%d", len(usage), len(reads), usage["/"].Metrics, directories)
	}
}

// spec: Reading 1 warmed binary catalogue row can borrow the decoder's path buffer without a heap allocation.
func TestPerfBorrowedCataloguePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "catalogue")
	writer, err := NewFileListCache(path, FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	const name = "/long/namespace/metric.wsp"
	for range 16 {
		if err := writer.Write(&FLCEntry{Path: name, DataPoints: 10}); err != nil {
			_ = writer.Close()
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := NewFileListCache(path, FLCVersion2, 'r')
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	binaryReader := reader.(*fileListCacheV2)
	var entry FLCEntry
	borrowed, err := binaryReader.readRecord(&entry)
	if err != nil || string(borrowed) != name {
		t.Fatalf("first row=%q, err=%v", borrowed, err)
	}
	if allocs := testing.AllocsPerRun(10, func() {
		row, err := binaryReader.readRecord(&entry)
		if err != nil || len(row) == 0 || &row[0] != &borrowed[0] || entry.DataPoints != 10 {
			t.Fatalf("decode did not borrow the row buffer: %q %+v %v", row, entry, err)
		}
	}); allocs != 0 {
		t.Fatalf("warmed catalogue decoder allocated %.0f objects per row", allocs)
	}
}

// spec: One mapped metric supplies 1 row hash shared by different namespace selections.
func TestPerfNamespaceRowReuse(t *testing.T) {
	snapshot := namespaceHashesSnapshot(t, []string{"prefix.parent.child.metric"})
	rows, err := snapshot.namespaceHashes("prefix")
	if err != nil || len(rows.hashes) != 1 {
		t.Fatalf("one metric should produce one row hash, got %+v, err=%v", rows, err)
	}
	const stored = uint64(42)
	rows.hashes[0] = stored
	for _, namespace := range []string{"parent", "parent.child"} {
		assembled, err := rows.cachedNamespaces(snapshot, "prefix", map[string]bool{namespace: true})
		if err != nil || !slices.Equal(assembled.names, []string{namespace}) || len(assembled.hashes) != 1 || !slices.Equal(assembled.hashes[0], []uint64{stored}) {
			t.Fatalf("selection %q did not reuse the row hash: %+v, err=%v", namespace, assembled, err)
		}
	}
}

// spec: A snapshot retains at most 2 assembled namespace lists per prefix.
func TestPerfNamespaceListBudget(t *testing.T) {
	snapshot := namespaceHashesSnapshot(t, []string{"prefix.a.metric", "prefix.b.metric", "prefix.c.metric"})
	rows, err := snapshot.namespaceHashes("prefix")
	if err != nil {
		t.Fatal(err)
	}
	for index, child := range []string{"a", "b", "c"} {
		include := map[string]bool{child: true}
		first, err := rows.cachedNamespaces(snapshot, "prefix", include)
		if err != nil {
			t.Fatal(err)
		}
		repeat, err := rows.cachedNamespaces(snapshot, "prefix", include)
		if err != nil || first != repeat || len(rows.assembled) != min(2, index+1) {
			t.Fatalf("selection %q: reused=%t resident=%d err=%v", child, repeat == first, len(rows.assembled), err)
		}
	}
}

// spec: Compressing an overlay uses one gzip member for a small workload and splits a large workload across no more than one member per available compression worker.
func TestPerfCompressedCatalogueMembers(t *testing.T) {
	const workers = 2
	for _, count := range []int{16_384, 131_072} {
		var compressed bytes.Buffer
		if err := writeFLCv2Members(&compressed, count, workers, func(_ int, entry *FLCEntry) {
			entry.Path = "/metric.wsp"
		}); err != nil {
			t.Fatal(err)
		}
		members := 0
		for compressed.Len() > 0 {
			member, err := gzip.NewReader(&compressed)
			if err != nil {
				t.Fatal(err)
			}
			member.Multistream(false)
			written, err := io.Copy(io.Discard, member)
			closeErr := member.Close()
			if err != nil || closeErr != nil || written == 0 {
				t.Fatalf("invalid gzip member: %d bytes, %v, close=%v", written, err, closeErr)
			}
			members++
		}
		want := 1
		if count > 16_384 {
			want = workers
		}
		if members != want {
			t.Fatalf("%d rows produced %d gzip members with %d available workers, want %d", count, members, workers, want)
		}
	}
}

// spec: Checking 2 sibling overlay namespaces with a long shared parent makes at most 75% of the allocations of independent lookups.
func TestPerfNamespaceLookupBudget(t *testing.T) {
	parent := strings.Repeat("common.", 16) + "parent"
	left, right := parent+".left", parent+".right"
	snapshot := namespaceHashesSnapshot(t, []string{left + ".metric", right + ".metric"})
	independent := testing.AllocsPerRun(5, func() {
		if !snapshot.namespaceExists(left) || !snapshot.namespaceExists(right) {
			t.Fatal("fixture namespaces not present")
		}
	})
	shared := testing.AllocsPerRun(5, func() {
		lookup := snapshot.namespaceLookup()
		if !lookup(left) || !lookup(right) {
			t.Fatal("shared namespace walk lost a namespace")
		}
	})
	if shared*4 > independent*3 {
		t.Fatalf("shared namespace lookup allocated %g versus %g independently", shared, independent)
	}
}

// spec: Looking up a mapped admission and its directory prefixes makes 0 heap allocations with caller-provided directory scratch.
func TestPerfSnapshotPrefixWalk(t *testing.T) {
	index := newAdmissionTestTrie(t, []string{"common.deep.parent.existing"}, false, nil)
	scratch := make([]*trieNode, 0, 32)
	if allocs := testing.AllocsPerRun(5, func() {
		dirs, missing := index.metricPath("common.deep.parent.new", scratch)
		if !missing || len(dirs) != 4 {
			t.Fatalf("found %d directory prefixes, missing=%t", len(dirs), missing)
		}
	}); allocs != 0 {
		t.Fatalf("mapped prefix walk allocated %.0f objects", allocs)
	}
}
