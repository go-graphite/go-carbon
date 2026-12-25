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
		ti.snapshot.admissionMemo = new(snapshotAdmissionMemo)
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
	const slots = snapshotAdmissionShards * snapshotAdmissionSlots
	collisions := make(map[uint64][]string)
	var names []string
	for i := 0; len(names) < 3; i++ {
		name := fmt.Sprintf("collision.metric.%d", i)
		slot := helper.HashString(name) % slots
		names = append(collisions[slot], name)
		collisions[slot] = names
	}
	ti := newAdmissionTestTrie(t, names[:2], true, nil)
	for _, name := range []string{names[0], names[2], names[1], names[2], names[0]} {
		_, isNew := ti.metricPath(name, nil)
		if isNew != (name == names[2]) {
			t.Fatalf("membership for %q after a slot collision differs", name)
		}
	}
	// Force a tag collision after the last lookup stored names[0].
	// Exact bytes still decide membership when the tag matches.
	hash := helper.HashString(names[2])
	ti.snapshot.admissionMemo.tags[hash%slots].Store(uint32(hash >> 32))
	if _, isNew := ti.metricPath(names[2], nil); !isNew {
		t.Fatal("tag collision was accepted as an exact match")
	}
	if found, err := ti.snapshot.containsMetricForAdmission(names[0], ".other"); found || err != nil {
		t.Fatalf("membership reused across file extensions: %t, %v", found, err)
	}
	if _, err := ti.snapshot.containsMetricForAdmission("bad\x00name", ".wsp"); err == nil {
		t.Fatal("admission accepted an embedded NUL")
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
