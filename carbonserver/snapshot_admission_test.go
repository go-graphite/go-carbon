package carbonserver

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blevesearch/vellum"
	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/points"
)

func newAdmissionTestTrie(t testing.TB, names []string, memo bool, estimateSize func(string) (int64, int64, int64), quotas ...*Quota) *trieIndex {
	t.Helper()
	keys := make([][]byte, len(names))
	for i, name := range names {
		var err error
		keys[i], err = encodeSnapshotPath(nil, metricStoreVirtualPath(name))
		if err != nil {
			t.Fatal(err)
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	data := buildTestFST(t, keys)
	index, err := vellum.Load(data)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	cursor, err := newFSTCursor(data)
	if err != nil {
		t.Fatal(err)
	}

	var metadata bytes.Buffer
	writer := snapshotMetadataWriter{w: &metadata}
	for range names {
		if err := writer.append([4]int64{7, 11, 13, 12345}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.finish(); err != nil {
		t.Fatal(err)
	}
	rows, err := openSnapshotMetadata(metadata.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	ti := newTrie(".wsp", 0, estimateSize)
	ti.snapshot = &indexSnapshot{index: index, keys: cursor, metadata: rows, manifest: indexSnapshotManifest{Records: uint64(len(names))}}
	if memo {
		ti.snapshot.admissionMemo = newSnapshotAdmissionMemo(uint64(len(names)))
	}
	throughputs, err := ti.applyQuotas(time.Hour, quotas...)
	if err != nil {
		t.Fatal(err)
	}
	ti.refreshUsage(throughputs)
	return ti
}

func TestSnapshotAdmissionMemoMatchesUncached(t *testing.T) {
	const expired = "full.expires"
	long := "room." + strings.Repeat("long.", 60) + "value"
	catalogue := []string{"full.expires", "full.keep", "limited.stored", "room.keep", long}
	limits := []*Quota{
		{Pattern: "/", Throughput: math.MaxInt64},
		{Pattern: "full", Metrics: 1, DroppingPolicy: QDPNew},
		{Pattern: "limited", Throughput: 12, DroppingPolicy: QDPNew},
		{Pattern: "room", Metrics: 100, DroppingPolicy: QDPNew},
	}
	type side struct {
		listener *CarbonserverListener
		current  *trieIndex
		next     *trieIndex
	}
	const workers = 4
	reachedEstimate := make(chan struct{}, 2*workers)
	continueEstimate := make(chan struct{})
	estimateSize := func(metric string) (int64, int64, int64) {
		if strings.HasPrefix(metric, "room.inflight.") {
			reachedEstimate <- struct{}{}
			<-continueEstimate
		}
		return 7, 11, 13
	}
	build := func(memo bool) side {
		l := NewCarbonserverListener(nil)
		current := newAdmissionTestTrie(t, catalogue, memo, estimateSize, limits...)
		next := newAdmissionTestTrie(t, catalogue[1:], memo, estimateSize, limits...)
		l.UpdateFileIndex(&fileIndex{trieIdx: current})
		return side{l, current, next}
	}
	fast, old := build(true), build(false)

	check := func(name string, count int, inCache bool) bool {
		t.Helper()
		ps := &points.Points{Metric: name, Data: make([]points.Point, count)}
		hash := helper.HashString(name)
		var fastState, oldState any
		got := fast.listener.ShouldThrottleMetricWithHash(ps, inCache, hash, &fastState)
		want := old.listener.ShouldThrottleMetricWithHash(ps, inCache, hash, &oldState)
		if got != want {
			t.Errorf("admission %q points=%d inCache=%t: memo throttled=%t, uncached=%t", name, count, inCache, got, want)
		}
		if strings.HasPrefix(name, "room.new.") {
			// Persist each side's accepted names to exercise its overlay.
			for _, outcome := range []struct {
				listener  *CarbonserverListener
				throttled bool
			}{{fast.listener, got}, {old.listener, want}} {
				if !outcome.throttled {
					index := outcome.listener.CurrentFileIndex().trieIdx
					if _, err := index.insert(metricStoreVirtualPath(name), 7, 11, 13, 12345); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		return got
	}
	if check(expired, 1, false) {
		t.Fatal("indexed metric was throttled before expiry")
	}
	random := rand.New(rand.NewSource(9807))
	workload := append(slices.Clone(catalogue), "room.new.one", "room.new.two", "full.new", "limited.new")
	run := func() {
		for range 200 {
			name := workload[random.Intn(len(workload))]
			check(name, random.Intn(4), random.Intn(4) == 0)
		}
	}
	run()
	if !check("limited.stored", 1, false) || !check("full.new", 1, false) {
		t.Fatal("workload missed the throughput or creation limit")
	}

	// All workers enter admission on the old generation, then pause
	// inside its usage check while both listeners publish the expiry.
	var wg sync.WaitGroup
	for i := range workers {
		for _, listener := range []*CarbonserverListener{fast.listener, old.listener} {
			wg.Go(func() {
				if listener == fast.listener && check("room.keep", 1, false) {
					t.Error("stored metric was throttled")
				}
				ps := points.OnePoint(fmt.Sprintf("room.inflight.%d", i), 1, 1)
				if listener.ShouldThrottleMetric(ps, false) {
					t.Error("in-flight creation was throttled")
				}
			})
		}
	}
	timeout := time.NewTimer(2 * time.Second)
	for range 2 * workers {
		select {
		case <-reachedEstimate:
		case <-timeout.C:
			close(continueEstimate)
			wg.Wait()
			t.Fatal("admissions did not reach the publication barrier")
		}
	}
	timeout.Stop()
	fast.listener.UpdateFileIndex(&fileIndex{trieIdx: fast.next})
	old.listener.UpdateFileIndex(&fileIndex{trieIdx: old.next})
	close(continueEstimate)
	wg.Wait()

	if !check(expired, 1, false) {
		t.Fatal("expired name bypassed the new generation's creation quota")
	}
	if check("full.keep", 1, false) || check("room.new.after", 1, false) {
		t.Fatal("published generation rejected a stored metric or a creation with headroom")
	}
	run()
	checkAdmissionTestState(t, fast.current, old.current)
	checkAdmissionTestState(t, fast.next, old.next)
}

func checkAdmissionTestState(t *testing.T, got, want *trieIndex) {
	t.Helper()
	if g, w := got.allMetrics('.'), want.allMetrics('.'); !slices.Equal(g, w) {
		t.Errorf("index contents differ: %v vs %v", g, w)
	}
	for name, g := range got.quotaNodes {
		w := want.quotaNodes[name]
		if w == nil || *g.usage != *w.usage {
			t.Errorf("quota %q usage differs", name)
		}
	}
	if len(got.quotaNodes) != len(want.quotaNodes) || got.throttledCreates.Load() != want.throttledCreates.Load() {
		t.Error("quota namespaces or create throttles differ")
	}
	got.throughputs.entries.Range(func(key, value any) bool {
		name := key.(string)
		g := value.(*throughputUsagePerNamespace).dpRecorder()
		if other := want.throughputs.load(name); other != nil {
			w := other.dpRecorder()
			if atomic.LoadInt64(&g.dataPoints) != atomic.LoadInt64(&w.dataPoints) || g.total() != w.total() {
				t.Errorf("throughput %q differs", name)
			}
			for i := range g.stripes {
				if g.stripes[i].n.Load() != w.stripes[i].n.Load() {
					t.Errorf("throughput %q differs on stripe %d", name, i)
				}
			}
		} else {
			t.Errorf("unexpected throughput recorder %q", name)
		}
		return true
	})
}

func TestSnapshotAdmissionMemoCollision(t *testing.T) {
	const stored = "collision.metric.one.latency"
	const neighbor = "collision.metric.two.latency"
	const missing = "collision.rubric.two.latency"
	ti := newAdmissionTestTrie(t, []string{stored, neighbor}, true, nil)
	snapshot := ti.snapshot
	memo := snapshot.admissionMemo

	// Publish both real snapshot names with the missing name's full hash.
	// The second entry shares an anchor and differs from the missing name
	// only in the shared prefix.
	hash := helper.HashString(missing)
	for _, name := range []string{stored, neighbor} {
		found, row, err := snapshot.metricRow(name, ".wsp")
		if !found || err != nil {
			t.Fatalf("snapshot membership for %q: %t, %v", name, found, err)
		}
		memo.remember(name, hash, row)
	}
	page := memo.page(hash).Load()
	if _, hit := memo.probe(page, neighbor, hash); !hit {
		t.Fatal("second name lost behind an identical fingerprint")
	}
	if _, isNew := ti.metricPath(missing, nil); !isNew {
		t.Fatal("fingerprint and middle collision with a different prefix was accepted")
	}
	if _, hit := memo.probe(page, "collision.metric.two.request", hash); hit {
		t.Fatal("fingerprint and middle collision with a different suffix was accepted")
	}
	if found, err := snapshot.containsMetricForAdmission(stored, ".other"); found || err != nil {
		t.Fatalf("membership reused across file extensions: %t, %v", found, err)
	}
	if _, err := snapshot.containsMetricForAdmission("bad\x00name", ".wsp"); err == nil {
		t.Fatal("admission accepted an embedded NUL")
	}
}

func TestSnapshotAdmissionMemoConcurrentFill(t *testing.T) {
	names := make([]string, 512)
	for i := range names {
		names[i] = fmt.Sprintf("concurrent.metric.%04d.latency", i)
	}
	snapshot := newAdmissionTestTrie(t, names, true, nil).snapshot

	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			<-start
			for i := range 2 * len(names) {
				name := names[(i+worker*7)%len(names)]
				found, err := snapshot.containsMetricForAdmission(name, ".wsp")
				if !found || err != nil {
					t.Errorf("stored name %q: found=%t, err=%v", name, found, err)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
}

func TestSnapshotAdmissionMemoArenaLimit(t *testing.T) {
	names := make([]string, 24)
	for i := range names {
		names[i] = string(rune('a'+i)) + strings.Repeat("x", snapshotAdmissionMaxName-1)
	}
	ti := newAdmissionTestTrie(t, names, true, nil)
	listener := NewCarbonserverListener(nil)
	listener.UpdateFileIndex(&fileIndex{trieIdx: ti})

	// The small catalogue gets one 64 KiB chunk, which fills before every
	// positive can be cached. Membership remains exact after it fills.
	for range 2 {
		for _, name := range names {
			if _, isNew := ti.metricPath(name, nil); isNew {
				t.Fatalf("stored name %c was lost at the arena limit", name[0])
			}
		}
	}
	hits := atomic.LoadUint64(&listener.metrics.SnapshotAdmissionMemoHit)
	misses := atomic.LoadUint64(&listener.metrics.SnapshotAdmissionMemoMiss)
	if hits == 0 || misses <= uint64(len(names)) || hits+misses != uint64(2*len(names)) {
		t.Fatalf("expected hits and FST fallbacks at the arena limit, got %d hits and %d misses", hits, misses)
	}
}

func BenchmarkSnapshotQuotaAdmission(b *testing.B) {
	const size = 32768
	existing := make([]string, size)
	missing := make([]string, size)
	for i := range existing {
		prefix := fmt.Sprintf("apps.region_%02d.service_%04d.worker_%02d.requests.duration.", i%32, i%2017, i%7)
		existing[i] = prefix + "latency.total"
		missing[i] = prefix + "latency.new"
	}
	ti := newAdmissionTestTrie(b, existing, true, func(string) (int64, int64, int64) { return 7, 11, 13 },
		&Quota{Pattern: "/", Metrics: size + 1, Throughput: math.MaxInt64, DroppingPolicy: QDPNew},
		&Quota{Pattern: "apps", Throughput: math.MaxInt64})
	l := NewCarbonserverListener(nil)
	l.UpdateFileIndex(&fileIndex{trieIdx: ti})
	for _, scenario := range []struct {
		name  string
		names []string
	}{
		{"existing_hot", existing[:4096]},
		{"existing_wide", existing},
		{"new", missing[:4096]},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			ps := points.OnePoint("", 1, 1)
			hashes := make([]uint64, len(scenario.names))
			for i, name := range scenario.names {
				var state any
				ps.Metric = name
				hashes[i] = helper.HashString(name)
				if l.ShouldThrottleMetricWithHash(ps, false, hashes[i], &state) {
					b.Fatal("unexpected throttle during warmup")
				}
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				var state any
				j := i & (len(scenario.names) - 1)
				ps.Metric = scenario.names[j]
				if l.ShouldThrottleMetricWithHash(ps, false, hashes[j], &state) {
					b.Fatal("unexpected throttle")
				}
				i++
			}
		})
	}
}
