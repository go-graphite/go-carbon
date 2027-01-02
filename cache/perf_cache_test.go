package cache

import (
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

// spec: A two-name point batch admits its first point before acquiring any lock for the second name.
func TestPerfPointBatchNoLookupAhead(t *testing.T) {
	core := New()
	defer core.Stop()
	const first, second = "batch.first", "batch.second"
	core.Add(points.OnePoint(first, 1, 1))
	core.Add(points.OnePoint(second, 1, 1))
	blocked := core.GetShard(second)
	if blocked == core.GetShard(first) {
		t.Fatal("fixture needs two shards")
	}
	admitted := make(chan string, 2)
	core.SetThrottle(func(batch *points.Points, _ bool) bool {
		admitted <- batch.Metric
		return false
	})
	blocked.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		core.AddPointBatch([][]byte{[]byte(first), []byte(second)}, []points.Point{{Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 2}})
	}()
	var beforeUnlock string
	select {
	case beforeUnlock = <-admitted:
	case <-time.After(200 * time.Millisecond):
	}
	blocked.mu.Unlock()
	<-done
	if beforeUnlock != first || len(admitted) != 1 || <-admitted != second {
		t.Fatalf("first admission before unblocking: %q", beforeUnlock)
	}
}

// spec: A resident plaintext name accepts 64 single-point appends with 0 heap allocations in warmed point storage.
func TestPerfPlainPointWarmAppend(t *testing.T) {
	core := New()
	defer core.Stop()
	const metric = "plaintext.a.resident.metric.name.longer.than.the.stack.string.buffer"
	name := []byte(metric)
	core.AddPoint(name, 1, 1)
	item := cachedItem(core, metric)
	item.compact.reserve(4096)
	const runs, pointsPerRun = 20, 64
	stamp := int64(1)
	allocs := testing.AllocsPerRun(runs, func() {
		for range pointsPerRun {
			stamp++
			core.AddPoint(name, 1, stamp)
		}
	})
	if allocs != 0 || item.count() != 1+(runs+1)*pointsPerRun {
		t.Fatalf("warm append allocations = %g, points = %d", allocs, item.count())
	}
}

// spec: A realtime Bloom filter sized for 10,000 names admits at most 10 false positives across 10,000 distinct nonmembers in the filter fixture.
func TestPerfRealtimeBloomFalsePositiveBudget(t *testing.T) {
	core := New()
	defer core.Stop()
	const size = 10000
	core.SetBloomSize(size)
	filter := core.newMetricCf.Load()
	if filter == nil {
		t.Fatal("missing configured realtime filter")
	}
	for index := range size {
		filter.Add(helper.HashString(fmt.Sprintf("realtime.present.%d", index)))
	}
	falsePositives := 0
	for index := range size {
		if filter.Has(helper.HashString(fmt.Sprintf("realtime.absent.%d", index))) {
			falsePositives++
		}
	}
	if falsePositives > 10 {
		t.Fatalf("realtime Bloom fixture returned %d false positives", falsePositives)
	}
}

// spec: Eight known names preseeded in the realtime filter make 0 catalogue lookups and 0 index notifications on admission.
func TestPerfRealtimeAdmissionUsesSeededHash(t *testing.T) {
	core := New()
	defer core.Stop()
	core.SetBloomSize(100)
	ready := make(chan string, 8)
	core.SetNewMetricsChan(ready)
	lookups := 0
	core.SetMetricExists(func(string) bool { lookups++; return false })
	filter := core.newMetricCf.Load()
	for index := range 8 {
		name := fmt.Sprintf("realtime.seeded.%d", index)
		filter.Add(helper.HashString(name))
		core.Add(points.OnePoint(name, 1, 1))
	}
	if lookups != 0 || len(ready) != 0 || core.Size() != 8 {
		t.Fatalf("lookups=%d notifications=%d points=%d", lookups, len(ready), core.Size())
	}
}

// spec: The write cache allocates no recent-name maps until cache scanning is enabled.
func TestPerfLazyRecentMetricShards(t *testing.T) {
	core := New()
	defer core.Stop()
	for index, shard := range core.data {
		if shard.adds != nil {
			t.Fatalf("shard %d allocated a disabled scan map", index)
		}
	}
	core.InitCacheScanAdds()
	for index, shard := range core.data {
		if shard.adds == nil {
			t.Fatalf("shard %d has no enabled scan map", index)
		}
	}
}

// spec: The cache preserves a configured limit of 8,589,934,609 points without truncation.
func TestPerfCachePointLimitWidth(t *testing.T) {
	core := New()
	defer core.Stop()
	const limit = 1<<33 + 17
	core.SetMaxSize(limit)
	if got := core.WriteoutState().MaxPoints; got != limit {
		t.Fatalf("point limit = %d, want %d", got, int64(limit))
	}
}

// spec: Read-mostly cache settings and the hot queue counters are separated by at least 128 bytes.
func TestPerfCacheSettingsSeparation(t *testing.T) {
	var core Cache
	settings := int(unsafe.Offsetof(core.settings))
	for _, hot := range []uintptr{unsafe.Offsetof(core.stat), unsafe.Offsetof(core.queueScratch)} {
		if distance := int(hot) - settings; distance > -128 && distance < 128 {
			t.Fatalf("settings are %d bytes from a hot field", distance)
		}
	}
}

// spec: Pending recovery can confirm metrics in other partitions while one partition is locked.
func TestPerfRecoveryConfirmationPartitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pending pendingRecovery
		byPartition := make(map[*pendingWrites]*points.Points)
		for index := range 1024 {
			batch := points.OnePoint(fmt.Sprintf("recovery.partition.%d", index), 1, 1)
			byPartition[pending.writesFor(batch)] = batch
		}
		if len(byPartition) < 2 {
			t.Fatal("all confirmations share one partition")
		}
		first := points.OnePoint("recovery.locked", 1, 1)
		blocked := pending.writesFor(first)
		delete(byPartition, blocked)
		pending.track(first)
		for _, batch := range byPartition {
			pending.track(batch)
		}
		blocked.mu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for _, batch := range byPartition {
				pending.persisted(batch)
			}
		}()
		synctest.Wait()
		var independent bool
		select {
		case <-done:
			independent = true
		default:
		}
		blocked.mu.Unlock()
		<-done
		if !independent {
			t.Fatal("confirmations waited for an unrelated partition")
		}
		for partition, batch := range byPartition {
			if _, tracked := partition.unpersisted[batch]; tracked {
				t.Fatalf("metric %q remained pending after confirmation", batch.Metric)
			}
		}
	})
}

// spec: A second 1,024-metric writeout plan reuses 1 scratch array and retains 0 metric names in it.
func TestPerfWriteoutScratchReuse(t *testing.T) {
	core := New()
	defer core.Stop()
	const metrics = 1024
	for index := range metrics {
		core.Add(points.OnePoint(fmt.Sprintf("writeout.scratch.%d", index), 1, 1))
	}
	first, _ := core.makeQueuePlan(time.Now(), false)
	array := scratchArray(core)
	second, _ := core.makeQueuePlan(time.Now(), false)
	if first.len() != metrics || second.len() != metrics || array == nil || scratchArray(core) != array {
		t.Fatalf("plans = %d and %d; reused scratch = %t", first.len(), second.len(), array != nil && scratchArray(core) == array)
	}
	requireCleanScratch(t, core)
}

// spec: An empty writeout queue makes 0 additional builds in 99 milliseconds after its first build.
func TestPerfEmptyQueueDebounce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := New()
		defer core.Stop()
		queue := core.WriteoutQueue()
		queue.update()
		abort := make(chan bool)
		done := make(chan string, 1)
		go func() { done <- queue.Get(abort) }()
		time.Sleep(99 * time.Millisecond)
		builds := atomic.LoadUint32(&core.stat.queueBuildCnt)
		close(abort)
		if got := <-done; got != "" || builds != 1 {
			t.Fatalf("empty queue returned %q after %d builds", got, builds)
		}
	})
}

// spec: Reading cache point, metric and in-flight counts takes 0 locks on a shard held by a writer.
func TestPerfCacheMetricReadsAvoidShardLocks(t *testing.T) {
	core := New()
	defer core.Stop()
	const name = "metrics.published"
	core.Add(points.OnePoint(name, 1, 1))
	core.PopNotConfirmed(name)
	core.Add(points.OnePoint(name, 2, 2))
	shard := core.GetShard(name)
	shard.mu.Lock()
	done := make(chan [3]int64, 1)
	go func() { done <- [3]int64{core.Size(), int64(core.Len()), int64(core.NotConfirmedLength())} }()
	var got [3]int64
	select {
	case got = <-done:
		shard.mu.Unlock()
	case <-time.After(200 * time.Millisecond):
		shard.mu.Unlock()
		<-done
		t.Fatal("metrics waited for a shard lock")
	}
	if got != [3]int64{1, 1, 1} {
		t.Fatalf("published point, metric and in-flight counts = %v", got)
	}
}

// spec: Appending 1 point through a resident stream identity needs no numeric slot hint when the direct item is bound.
func TestPerfStreamPointUsesDirectHint(t *testing.T) {
	core := New()
	defer core.Stop()
	name := []byte("stream.direct.no.slot.probe")
	series := core.ResolveStreamName(name).(*StreamSeries)
	core.addStreamSeries(series, 1, 1)
	series.hint.Store(series.hint.Load()&^0xffffff | 0xffffff)
	if !core.tryStreamPoint(series, 2, 2) || len(core.Get(string(name))) != 2 {
		t.Fatal("direct resident append depended on the numeric slot hint")
	}
}

// spec: A 256-second window of writeout deadlines uses 1 counter page and 0 tree nodes.
func TestPerfWriteoutDeadlineCounters(t *testing.T) {
	var counts timeCounts
	for second := range int64(256) {
		counts.add(second, 1)
	}
	pages := 0
	for _, page := range counts.pages {
		if page != nil {
			pages++
		}
	}
	if pages != 1 || counts.tree.root != nil || counts.through(127) != 128 || counts.through(255) != 256 {
		t.Fatalf("deadline index pages = %d, tree = %t, prefix counts = %d/%d", pages, counts.tree.root != nil, counts.through(127), counts.through(255))
	}
}

// A sentinel beyond the empty slot distinguishes a bounded miss from a full-table search.
// spec: With cache batching enabled, an empty-slot miss invalidates 4 deadline summaries without probing beyond that slot.
func TestPerfDeadlineInvalidationStopsAtEmptySlot(t *testing.T) {
	var items itemMap
	items.slots = make([]itemSlot, 1024)
	items.control = make([]byte, len(items.slots))
	metric := newItem("writeout.deadline.absent", 0)
	home := int(xxh3.HashString(metric.Metric)>>shardBits) & 1023
	items.slots[(home+256)&1023].item = metric
	now := time.Now()
	items.deadlines = &queueDeadlines{next: []time.Time{now, now, now, now}}
	items.invalidateItemDeadline(metric)
	for index, deadline := range items.deadlines.next {
		if !deadline.IsZero() {
			t.Fatalf("miss left deadline summary %d after probing past the empty slot", index)
		}
	}
}

// spec: After 1 successful realtime notification, a popped and reinserted name generates 0 duplicate notifications in the filtered channel.
func TestPerfRealtimeFilterDeduplicatesAcrossPop(t *testing.T) {
	core := New()
	defer core.Stop()
	core.SetBloomSize(100)
	ready := make(chan string, 2)
	core.SetNewMetricsChan(ready)
	const name = "realtime.filtered.name"
	core.Add(points.OnePoint(name, 1, 1))
	if len(ready) != 1 || <-ready != name {
		t.Fatal("new name did not notify the index exactly once")
	}
	core.Pop(name)
	core.Add(points.OnePoint(name, 1, 2))
	if len(ready) != 0 || core.Size() != 1 {
		t.Fatal("known name notified the index again or lost its point")
	}
}

// spec: Popping 1 queued metric removes all its point-buffer bytes from published queued storage before confirmation.
func TestPerfPointBytesExcludeInFlight(t *testing.T) {
	core := New()
	defer core.Stop()
	const name = "point.bytes.flight"
	for index := range int64(64) {
		core.AddPoint([]byte(name), 1, index+1)
	}
	item := cachedItem(core, name)
	if want := int64(cap(item.compact.buf)); want == 0 || core.PointBytes() != want {
		t.Fatalf("point bytes = %d, queued capacity = %d", core.PointBytes(), want)
	}
	batch, ok := core.PopNotConfirmed(name)
	if !ok || len(batch.Data) != 64 || core.PointBytes() != 0 {
		t.Fatalf("after pop: found=%t, retained queued bytes=%d", ok, core.PointBytes())
	}
	core.Confirm(batch)
}

// spec: An accepted point diverted to the text recovery log makes 1 sink write without acquiring its cache shard lock.
func TestPerfTextDiversionBypassesShard(t *testing.T) {
	core := New()
	defer core.Stop()
	var writes atomic.Int32
	written := make(chan struct{}, 1)
	core.DivertToXlog(perfDumpWriter(func(data []byte) (int, error) {
		if writes.Add(1) == 1 {
			written <- struct{}{}
		}
		return len(data), nil
	}))
	const name = "xlog.diverted"
	shard := core.GetShard(name)
	shard.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		core.Add(points.OnePoint(name, 1, 1))
	}()
	var unlocked bool
	select {
	case <-written:
		unlocked = true
	case <-time.After(200 * time.Millisecond):
	}
	shard.mu.Unlock()
	<-done
	if !unlocked || writes.Load() != 1 || core.Size() != 0 {
		t.Fatalf("diversion before unlock=%t, writes=%d, cache points=%d", unlocked, writes.Load(), core.Size())
	}
}

// spec: A warmed 1,024-name writeout plan allocates at most 8 heap objects rather than one per candidate.
func TestPerfWriteoutPlanAllocations(t *testing.T) {
	core := New()
	defer core.Stop()
	if err := core.SetWriteStrategy("max"); err != nil {
		t.Fatal(err)
	}
	for index := range 1024 {
		core.Add(points.OnePoint(fmt.Sprintf("writeout.alloc.%d", index), 1, 1))
	}
	now := time.Now()
	var plan queuePlan
	allocs := testing.AllocsPerRun(10, func() { plan, _ = core.makeQueuePlan(now, false) })
	if plan.len() != 1024 || allocs > 8 {
		t.Fatalf("plan has %d metrics and allocated %g heap objects", plan.len(), allocs)
	}
}

// Hiding the exact-match tag leaves the resident slot and its generation intact.
// spec: A warm point reference appends 1 point without probing the item map by name.
func TestPerfPointRefUsesResidentSlot(t *testing.T) {
	core := New()
	defer core.Stop()
	const metric = "point.ref.slot.without.name.probe"
	name := []byte(metric)
	var ref PointRef
	core.AddPointRef(&ref, name, 1, 1)
	if ref.generation == 0 {
		t.Fatal("cold append did not initialize the reference")
	}
	shard := core.data[ref.shard]
	item := shard.items.slots[ref.slot].item
	tag := shard.items.control[ref.slot]
	shard.items.control[ref.slot] = 1
	core.AddPointRef(&ref, name, 2, 2)
	shard.items.control[ref.slot] = tag
	if item.count() != 2 {
		t.Fatal("warm reference did not append to the resident slot")
	}
}

// spec: During startup capture, the first 3 of 4 dispatches choose available batches of at least 384 points over a thin batch.
func TestPerfCapturePrefersRichBatches(t *testing.T) {
	core := New()
	defer core.Stop()
	core.SetCaptureDrain(true)
	core.Add(points.OnePoint("capture.thin", 1, 1))
	for index := range 3 {
		name := fmt.Sprintf("capture.rich.%d", index)
		core.AddPoints([]byte(name), make([]points.Point, 384))
	}
	queue := core.WriteoutQueue()
	queue.update()
	for index := range 4 {
		name := queue.TryGet()
		batch, ok := core.Pop(name)
		want := 384
		if index == 3 {
			want = 1
		}
		if !ok || len(batch.Data) != want {
			t.Fatalf("dispatch %d: %q, want %d points", index+1, name, want)
		}
	}
}

// spec: Reading a queued 64-point batch allocates at most 1 heap object for the decoded points and does not copy the encoded prefix.
func TestPerfQueuedReadSharesEncodedSnapshot(t *testing.T) {
	core := New()
	defer core.Stop()
	const name = "snapshot.queued"
	for index := range int64(64) {
		core.AddPoint([]byte(name), 1, index+1)
	}
	var result []points.Point
	allocs := testing.AllocsPerRun(20, func() { result = core.Get(name) })
	if len(result) != 64 || result[63] != (points.Point{Value: 1, Timestamp: 64}) {
		t.Fatalf("queued read returned unexpected points: %v", result)
	}
	if !raceDetector && allocs > 1 {
		t.Fatalf("queued read returned %d points with %g heap allocations", len(result), allocs)
	}
}

// spec: Dispatching 4 ready names immediately after a writeout refresh makes 0 extra queue builds.
func TestPerfReadyPlanDrainsWithoutRebuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := New()
		defer core.Stop()
		for index := range 4 {
			core.Add(points.OnePoint(fmt.Sprintf("planned.metric.%d", index), 1, 1))
		}
		queue := core.WriteoutQueue()
		queue.update()
		abort := make(chan bool)
		defer close(abort)
		for range 4 {
			if name := queue.Get(abort); name == "" {
				t.Fatal("ready plan did not provide a name")
			} else if _, ok := core.Pop(name); !ok {
				t.Fatalf("ready plan returned %q more than once", name)
			}
		}
		if builds := atomic.LoadUint32(&core.stat.queueBuildCnt); builds != 1 {
			t.Fatalf("dispatch made %d queue builds", builds-1)
		}
	})
}
