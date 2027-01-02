package carbonserver

import (
	"math"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/points"
)

// The old admission path checked metric membership twice for every new name,
// then walked snapshot prefixes interleaved with mutable directory lookups.
func throttleBeforeRejectedPathMemo(ti *trieIndex, ps *points.Points, inCache bool, hash uint64) bool {
	route := ti.throughputs.routes.Load().resolve(ps.Metric)
	if ti.checkThroughput(ps, route.namespaces, hash) {
		return true
	}
	if inCache {
		return false
	}
	name := ps.Metric
	if _, isNew := ti.metricPath(name, nil); !isNew {
		return false
	}
	if found, err := ti.snapshot.containsMetric(name, ti.fileExt); err == nil && found {
		return false
	}
	if _, isNew := ti.metricPathMutable(name, nil); !isNew {
		return false
	}
	dirs := []*trieNode{ti.root}
	cursor := ti.snapshot.keys
	root := cursor.accept(cursor.start(), 0)
	state := root
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '.' {
			c = 0
		}
		if state.ok {
			state = cursor.accept(state, c)
		}
		if name[i] != '.' {
			continue
		}
		prefix := name[:i]
		exists := state.ok
		if prefix == "" || prefix == "/" {
			exists = root.ok
		}
		if !exists && ti.mutableDirectory(prefix) == nil {
			break
		}
		dirs = append(dirs, ti.snapshot.directoryNode(prefix))
	}
	return ti.throttleUsage(ps, dirs) || ti.maxCreatesThrottle()
}

// spec: An unchanged quota denial reuses the immutable path after 2 rejections without bypassing live quota checks.
func TestPerfRejectedMetricPathsMatchPreviousAdmission(t *testing.T) {
	base := []string{"full.keep", "open.keep", "parent.snapshot.keep", "rate.keep", "room.keep", "size.keep"}
	rules := func(fullLimit int64, policy QuotaDroppingPolicy) []*Quota {
		return []*Quota{
			{Pattern: "/", Metrics: 1, Throughput: math.MaxInt64, DroppingPolicy: QDPNone},
			{Pattern: "full", Metrics: fullLimit, DroppingPolicy: policy},
			{Pattern: "parent", Namespaces: 1, DroppingPolicy: QDPNew},
			{Pattern: "rate", Throughput: 7, DroppingPolicy: policy},
			{Pattern: "room", Metrics: 2, DroppingPolicy: policy},
			{Pattern: "size", LogicalSize: 15, DroppingPolicy: QDPNew},
		}
	}
	logical := int64(9)
	estimate := func(string) (int64, int64, int64) { return logical, 11, 13 }
	listeners := [2]*CarbonserverListener{NewCarbonserverListener(nil), NewCarbonserverListener(nil)}
	var indexes [2]*trieIndex
	publish := func(catalogue []string) {
		for i, listener := range listeners {
			indexes[i] = newAdmissionTestTrie(t, catalogue, true, estimate, rules(1, QDPNew)...)
			listener.UpdateFileIndex(&fileIndex{trieIdx: indexes[i]})
		}
	}
	publish(base)
	var data [5]points.Point
	admit := func(name string, hash uint64, count int, inCache bool) bool {
		t.Helper()
		ps := &points.Points{Metric: name, Data: data[:count]}
		var state any
		got := listeners[0].ShouldThrottleMetricWithHash(ps, inCache, hash, &state)
		want := throttleBeforeRejectedPathMemo(indexes[1], ps, inCache, hash)
		if got != want {
			t.Fatalf("%q points=%d inCache=%t: got throttle=%t, want %t", name, count, inCache, got, want)
		}
		return got
	}
	expect := func(name string, hash uint64, rejected bool) {
		t.Helper()
		if admit(name, hash, 2, false) != rejected {
			t.Fatalf("%q: expected throttle=%t", name, rejected)
		}
	}
	insert := func(name string) {
		t.Helper()
		for _, ti := range indexes {
			if _, err := ti.insert(metricStoreVirtualPath(name), 7, 11, 13, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	checkState := func() {
		t.Helper()
		checkAdmissionTestState(t, indexes[0], indexes[1])
		got, want := listeners[0].metrics, listeners[1].metrics
		if got.SnapshotAdmissionMemoHit != want.SnapshotAdmissionMemoHit || got.SnapshotAdmissionMemoMiss != want.SnapshotAdmissionMemoMiss {
			t.Fatalf("snapshot membership counters differ: hit %d/%d, miss %d/%d", got.SnapshotAdmissionMemoHit, want.SnapshotAdmissionMemoHit, got.SnapshotAdmissionMemoMiss, want.SnapshotAdmissionMemoMiss)
		}
	}
	refresh := func() {
		t.Helper()
		checkState()
		for _, ti := range indexes {
			ti.refreshUsage(ti.throughputs)
			slices.SortFunc(ti.qauMetrics, func(a, b points.Points) int { return strings.Compare(a.Metric, b.Metric) })
		}
		if !reflect.DeepEqual(indexes[0].qauMetrics, indexes[1].qauMetrics) {
			t.Fatal("reported quota usage or throttled counters differ")
		}
	}
	apply := func(quotas []*Quota) {
		t.Helper()
		checkState()
		for _, ti := range indexes {
			if _, err := ti.applyQuotas(time.Hour, quotas...); err != nil {
				t.Fatal(err)
			}
		}
	}

	const full = "full.new"
	fullHash := helper.HashString(full)
	expect(full, fullHash, true)
	if indexes[0].rejectedPaths.Load().lookup(full, fullHash) != nil {
		t.Fatal("allocated a memo entry for the first rejection")
	}
	expect(full, fullHash, true)
	if indexes[0].rejectedPaths.Load().lookup(full, fullHash) == nil {
		t.Fatal("rejected name was not memoized")
	}
	expect(full, fullHash, true)
	expect("open.collision", fullHash, false) // identical supplied hash, different namespace

	const overlay = "parent.overlay.target"
	overlayHash := helper.HashString(overlay)
	expect(overlay, overlayHash, true)
	expect(overlay, overlayHash, true)
	insert("parent.overlay.sibling")
	expect(overlay, overlayHash, false) // the extra child namespace is now indexed
	apply(append(rules(1, QDPNew), &Quota{Pattern: "parent.overlay", Metrics: 1, DroppingPolicy: QDPNew}))
	expect(overlay, overlayHash, true)
	insert(overlay)
	expect(overlay, overlayHash, false) // the exact file is now indexed

	const sized = "size.new"
	sizeHash := helper.HashString(sized)
	expect(sized, sizeHash, true)
	expect(sized, sizeHash, true)
	logical = 7
	expect(sized, sizeHash, false)
	logical = 9
	expect(sized, sizeHash, true)

	const room = "room.new"
	roomHash := helper.HashString(room)
	expect(room, roomHash, false)
	insert("room.added")
	expect(room, roomHash, false)
	refresh()
	expect(room, roomHash, true)
	apply(rules(1, QDPNone))
	expect(full, fullHash, false) // now count overage and admit

	const limited = "open.create_limit"
	limitedHash := helper.HashString(limited)
	for _, ti := range indexes {
		ti.maxCreatesTicker = &helper.ThrottleTicker{C: make(chan bool, 1)}
	}
	expect(limited, limitedHash, true)
	expect(limited, limitedHash, true)
	for _, ti := range indexes {
		ti.maxCreatesTicker.C <- true
	}
	expect(limited, limitedHash, false)
	for _, ti := range indexes {
		close(ti.maxCreatesTicker.C)
	}

	random := rand.New(rand.NewSource(6101))
	workload := append(slices.Clone(base), full, overlay, room, sized, limited, "rate.new", "rate.more", "full.other", "open.another", "parent.pending.deep.metric")
	for epoch := range 12 {
		if epoch == 6 {
			checkState()
			publish(append(slices.Clone(base), full))
			expect(full, fullHash, false)
		}
		for range 128 {
			name := workload[random.Intn(len(workload))]
			admit(name, helper.HashString(name), random.Intn(len(data)), random.Intn(5) == 0)
			if random.Intn(19) == 0 {
				insert(name)
			}
		}
		refresh()
		policies := []QuotaDroppingPolicy{QDPNone, QDPNew}
		apply(rules(1+random.Int63n(3), policies[random.Intn(len(policies))]))
	}
	checkState()
}
