package cache

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/points"
)

var pendingFixtureNames = [...]string{
	"cache.1.2.bin", "input.1.2.bin", ".pending-index-2.bin", recovery.ManifestName,
}

// Reuse the published bytes. Each test opens and retires its own files.
var pendingFixtureData = sync.OnceValues(func() ([4][]byte, error) {
	return encodePendingFixture(nil)
})

var knownPendingFixtureData = sync.OnceValues(func() ([4][]byte, error) {
	return encodePendingFixture(func(name string) bool { return name == "metric" })
})

func encodePendingFixture(known func(string) bool) ([4][]byte, error) {
	builder := recovery.NewBuilder(known)
	var source [4][]byte
	for file, values := range [][]*points.Points{
		{points.OnePoint("metric", 1, 1), points.OnePoint("other", 5, 1), points.OnePoint("metric", 2, 2)},
		{points.OnePoint("metric", 3, 1), points.OnePoint("other", 6, 2)},
	} {
		for _, p := range values {
			raw := p.AppendBinary(nil)
			source[file] = append(source[file], raw...)
			if err := builder.Add(file, p, len(raw)); err != nil {
				return source, err
			}
		}
	}
	var index bytes.Buffer
	if err := builder.Write(&index); err != nil {
		return source, err
	}
	source[2] = index.Bytes()

	// Publish binds the manifest to the package directory's identity.
	dir, err := os.MkdirTemp("", "cache-pending-fixture-")
	if err != nil {
		return source, err
	}
	defer os.RemoveAll(dir)
	var files [3]recovery.File
	for i := range files {
		path := filepath.Join(dir, pendingFixtureNames[i])
		if err := os.WriteFile(path, source[i], 0600); err != nil {
			return source, err
		}
		files[i], err = recovery.Describe(path)
		if err != nil {
			return source, err
		}
	}
	if err := recovery.Publish(dir, ".", files[0], files[1], files[2], "test-read-index"); err != nil {
		return source, err
	}
	source[3], err = os.ReadFile(filepath.Join(dir, recovery.ManifestName))
	return source, err
}

func pendingFixture(t testing.TB) *recovery.Bundle {
	t.Helper()
	return pendingFixtureWithKnown(t, false)
}

func pendingFixtureWithKnown(t testing.TB, known bool) *recovery.Bundle {
	t.Helper()
	load := pendingFixtureData
	if known {
		load = knownPendingFixtureData
	}
	source, err := load()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for i, name := range pendingFixtureNames {
		if err := os.WriteFile(filepath.Join(dir, name), source[i], 0600); err != nil {
			t.Fatal(err)
		}
	}
	bundle, err := recovery.OpenBundle(dir, ".")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bundle.Close() })
	return bundle
}

// One saved metric stays unclaimed while an active metric receives normal
// single-point traffic and repeated persistence batches. Source retirement and
// byte ordering remain covered by the recovery oracle tests below.
func BenchmarkPendingRecoveryRepeatedLivePoints(b *testing.B) {
	c := New()
	if err := c.AttachPendingRecovery(pendingFixture(b)); err != nil {
		b.Fatal(err)
	}
	metric := []byte("metric")
	c.AddPoint(metric, 7, 7)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.AddPoint(metric, float64(i), int64(i))
		if i%128 == 127 {
			batch, ok := c.PopNotConfirmed("metric")
			if !ok {
				b.Fatal("missing live batch")
			}
			c.Confirm(batch)
		}
	}
}

func TestLivePointWithPendingRecoveryKeepsBitsAndRetryOrder(t *testing.T) {
	t.Parallel()
	c := New()
	if err := c.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	name := []byte("metric")
	want := []points.Point{{Value: 1, Timestamp: 1}, {Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 1}}
	check := func() {
		t.Helper()
		got := c.Get("metric")
		if len(got) != len(want) {
			t.Fatalf("history length %d, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i].Timestamp != want[i].Timestamp || math.Float64bits(got[i].Value) != math.Float64bits(want[i].Value) {
				t.Fatalf("history point %d differs", i)
			}
		}
	}
	for i, bits := range []uint64{0x8000000000000000, 0x3ff0000000000001, 0x7ff8000000000012, 1} {
		point := points.Point{Timestamp: int64(20 - i), Value: math.Float64frombits(bits)}
		c.AddPoint(name, point.Value, point.Timestamp)
		want = append(want, point)
		check()
	}
	// The input buffer can be reused; cached names must own their bytes.
	name[0] = 'x'
	c.AddPoint(name, 123, 1)
	name[0] = 'm'
	check()
	batch, ok := c.PopNotConfirmed("metric")
	if !ok {
		t.Fatal("missing history batch")
	}
	c.AddPoint(name, 99, 1)
	want = append(want, points.Point{Value: 99, Timestamp: 1})
	c.Requeue(batch)
	check()
	if err := c.FinishPendingRecovery(); err == nil {
		t.Fatal("source retired before pending history persisted")
	}
}

func TestPendingReadHandoffAndPersistence(t *testing.T) {
	bundle := pendingFixture(t)
	c := New()
	if err := c.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	want := []points.Point{{Value: 1, Timestamp: 1}, {Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 1}}
	if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
		t.Fatal("unclaimed history", got)
	}
	if c.IsEmpty() {
		t.Fatal("unclaimed source reported empty")
	}
	// Reads overlap the actual source-to-cache handoff and repeated failed writes.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var reads atomic.Int64
	ready := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
				t.Errorf("history gap during handoff: %v", got)
				return
			}
			if reads.Add(1) == 1 {
				close(ready)
			}
		}
	}()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("concurrent reader did not start")
	}
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		batch, ok := c.PopNotConfirmed("metric")
		if !ok {
			t.Fatal("missing queued recovery batch")
		}
		if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
			t.Fatal("inflight history missing", got)
		}
		c.Requeue(batch)
	}
	close(stop)
	wg.Wait()
	if reads.Load() == 0 {
		t.Fatal("no concurrent recovery read")
	}
	if err := c.FinishPendingRecovery(); err == nil {
		t.Fatal("source retired before persistence")
	}
	for _, name := range []string{"metric", "other"} {
		p, ok := c.PopNotConfirmed(name)
		if !ok {
			t.Fatal(name)
		}
		c.Confirm(p)
	}
	if !c.IsEmpty() {
		t.Fatal("confirmed recovery not empty")
	}
	if err := c.FinishPendingRecovery(); err != nil {
		t.Fatal(err)
	}
	if c.pending.Load() != nil {
		t.Fatal("source retained after durable drain")
	}
	c.Add(points.OnePoint("metric", 4, 1))
	if got := c.Get("metric"); !reflect.DeepEqual(got, []points.Point{{Value: 4, Timestamp: 1}}) {
		t.Fatal("new live input", got)
	}
}

// spec: Replaying 3 points for a preclassified saved name makes 0 discovery lookups.
func TestPerfPendingPreparedNamesAvoidRepeatedDiscovery(t *testing.T) {
	t.Parallel()
	for _, prepared := range []bool{false, true} {
		name := "unprepared"
		if prepared {
			name = "prepared"
		}
		t.Run(name, func(t *testing.T) {
			c := New()
			c.SetBloomSize(10000)
			names := make(chan string, 4)
			c.SetNewMetricsChan(names)
			lookups := 0
			c.SetMetricExists(func(string) bool {
				lookups++
				return false
			})
			attach := c.AttachPendingRecovery
			if prepared {
				attach = c.AttachPendingRecoveryWithPreparedNames
			}
			if err := attach(pendingFixture(t)); err != nil {
				t.Fatal(err)
			}
			c.AddRecovered(points.OnePoint("metric", 7, 3))
			c.AddRecovered(points.OnePoint("metric", 8, 4))
			c.Add(points.OnePoint("metric", 9, 5))
			want := []points.Point{{Value: 1, Timestamp: 1}, {Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 1}, {Value: 7, Timestamp: 3}, {Value: 8, Timestamp: 4}, {Value: 9, Timestamp: 5}}
			if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
				t.Fatal("history/arrival order changed", got)
			}
			knownLookups := 1
			if prepared {
				knownLookups = 0
			}
			if lookups != knownLookups || len(names) != knownLookups {
				t.Fatal("saved-name discovery", lookups, len(names))
			}
			if len(names) != 0 && <-names != "metric" {
				t.Fatal("wrong saved-name notification")
			}
			// Tail-only names have not passed pending-name preparation and must
			// still enter the normal discovery path.
			c.AddRecovered(points.OnePoint("tail.only", 10, 6))
			if lookups != knownLookups+1 || len(names) != 1 || <-names != "tail.only" {
				t.Fatal("new tail metric was suppressed", lookups)
			}
		})
	}
}

// The persister drops a metric it cannot store with Pop. A saved metric dropped
// that way must not keep pending recovery from draining.
// spec: Dropping the last of 2 restored metrics leaves 0 outstanding batches to pin the checkpoint.
func TestPerfPendingRecoveryRetiresDroppedMetric(t *testing.T) {
	t.Parallel()
	c := New()
	if err := c.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	p, ok := c.PopNotConfirmed("metric")
	if !ok {
		t.Fatal("missing recovered metric")
	}
	c.Confirm(p)
	if _, ok := c.Pop("other"); !ok {
		t.Fatal("missing recovered metric to drop")
	}
	if n := c.PendingOutstanding(); n != 0 {
		t.Fatalf("pending outstanding = %d after every saved metric was written or dropped", n)
	}
	if err := c.FinishPendingRecovery(); err != nil {
		t.Fatal(err)
	}
}

// A saved metric whose file the persister cannot update keeps failing. After
// pendingWriteAttempts failed writes recovery stops waiting for it, while its
// points stay in the cache for further retries.
func TestPendingRecoverySettlesRepeatedlyFailingMetric(t *testing.T) {
	t.Parallel()
	c := New()
	if err := c.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	want := c.Get("metric")
	for attempt := 1; attempt <= pendingWriteAttempts; attempt++ {
		if n := c.PendingOutstanding(); n != 2 {
			t.Fatalf("before failed write %d: outstanding = %d, want 2", attempt, n)
		}
		p, ok := c.PopNotConfirmed("metric")
		if !ok {
			t.Fatal("missing recovered metric")
		}
		c.Requeue(p)
	}
	if n := c.PendingOutstanding(); n != 1 {
		t.Fatalf("outstanding = %d after %d failed writes, want 1", n, pendingWriteAttempts)
	}
	if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
		t.Fatal("settled metric lost points", got)
	}
	p, ok := c.PopNotConfirmed("other")
	if !ok {
		t.Fatal("missing recovered metric")
	}
	c.Confirm(p)
	if err := c.FinishPendingRecovery(); err != nil {
		t.Fatal(err)
	}
	if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
		t.Fatal("points lost when recovery retired", got)
	}
}

func TestPendingRecoveryCapacityAndCancellation(t *testing.T) {
	c := New()
	c.SetMaxSize(2)
	if err := c.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- c.RecoverPending(stop, 0) }()
	deadline := time.Now().Add(time.Second)
	for c.Size() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if c.Size() == 0 {
		t.Fatal("one oversized metric must make progress")
	}
	close(stop)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected incomplete recovery")
		}
	case <-time.After(time.Second):
		t.Fatal("recovery ignored cancellation")
	}
	if c.IsEmpty() {
		t.Fatal("cancellation lost source")
	}
	if len(c.Get("metric")) != 3 || len(c.Get("other")) != 2 {
		t.Fatal("cancellation lost readable history")
	}
}

func TestPendingRecoveryRejectsInvalidAttach(t *testing.T) {
	t.Parallel()
	c := New()
	c.Add(points.OnePoint("existing", 1, 1))
	bundle := pendingFixture(t)
	if err := c.AttachPendingRecovery(bundle); err == nil {
		t.Fatal("attached to nonempty cache")
	}
	c.Pop("existing")
	if err := c.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	if err := c.AttachPendingRecovery(bundle); err == nil {
		t.Fatal("attached twice")
	}
}

// A live write may arrive before RecoverPending reaches the metric. Its saved
// history must enter the same item first, and the sources may retire only after
// that item (not merely the claim) is confirmed on disk.
func TestLiveWriteClaimsSavedHistoryFirst(t *testing.T) {
	t.Parallel()
	bundle := pendingFixture(t)
	c := New()
	if err := c.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	if !c.Has("metric") || !c.Has("other") || c.Has("absent") {
		t.Fatal("pending metrics invisible to Has")
	}
	c.Add(points.OnePoint("metric", 9, 10))
	want := []points.Point{{Value: 1, Timestamp: 1}, {Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 1}, {Value: 9, Timestamp: 10}}
	if got := c.Get("metric"); !reflect.DeepEqual(got, want) {
		t.Fatal("live write did not follow saved history", got)
	}
	if got := c.PendingOutstanding(); got != 2 { // "other" unclaimed + "metric" unpersisted
		t.Fatal("outstanding", got)
	}
	batch, ok := c.PopNotConfirmed("metric")
	if !ok || !reflect.DeepEqual(batch.Data, want) {
		t.Fatal("persister batch differs", batch)
	}
	// A later live point creates a new item; a failed write merges back.
	c.Add(points.OnePoint("metric", 11, 12))
	c.Requeue(batch)
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := c.FinishPendingRecovery(); err == nil {
		t.Fatal("retired with unpersisted saved history")
	}
	for _, name := range []string{"metric", "other"} {
		p, ok := c.PopNotConfirmed(name)
		if !ok {
			t.Fatal(name)
		}
		if name == "metric" && len(p.Data) != 5 {
			t.Fatal("requeued batch lost points", p.Data)
		}
		c.Confirm(p)
	}
	if got := c.PendingOutstanding(); got != 0 {
		t.Fatal("outstanding after confirm", got)
	}
	if err := c.FinishPendingRecovery(); err != nil {
		t.Fatal(err)
	}
}

// A dump taken mid-recovery must hold unclaimed saved metrics as well as
// claimed ones still in cache, each exactly once and in replay order.
func TestDumpDuringPendingRecovery(t *testing.T) {
	t.Parallel()
	bundle := pendingFixture(t)
	c := New()
	if err := c.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	c.Add(points.OnePoint("metric", 9, 10))
	got := map[string][]points.Point{}
	if err := c.DumpPoints(func(p *points.Points) error {
		got[p.Metric] = append(got[p.Metric], p.Data...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string][]points.Point{
		"metric": {{Value: 1, Timestamp: 1}, {Value: 2, Timestamp: 2}, {Value: 3, Timestamp: 1}, {Value: 9, Timestamp: 10}},
		"other":  {{Value: 5, Timestamp: 1}, {Value: 6, Timestamp: 2}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("dump during recovery", got)
	}
}

// Raw-copied unclaimed records must restore exactly like the decoded ones,
// each metric once, across any number of parts.
// spec: Splitting a 2-name pending checkpoint into up to 7 segments writes the unclaimed name exactly once and the claimed name 0 times.
func TestPerfDumpPendingRangesCoverEachMetricOnce(t *testing.T) {
	t.Parallel()
	bundle := pendingFixture(t)
	c := New()
	if err := c.AttachPendingRecovery(bundle); err != nil {
		t.Fatal(err)
	}
	c.Add(points.OnePoint("metric", 9, 10)) // claimed: must come from the cache instead
	for _, parts := range []int{1, 2, 3, 7} {
		path := filepath.Join(t.TempDir(), "dump.bin")
		w, err := recovery.NewWriter(path, 0, 1<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = w.WriteSegments(parts, 2, func(seg int, out *recovery.Segment) error { return c.DumpPendingRange(seg, parts, out) }); err != nil {
			t.Fatal(err)
		}
		if _, err = w.Close(); err != nil {
			t.Fatal(err)
		}
		got := map[string][]points.Point{}
		f, _ := os.Open(path)
		err = points.ReadBinary(f, func(p *points.Points) { got[p.Metric] = append(got[p.Metric], p.Data...) })
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		want := map[string][]points.Point{"other": {{Value: 5, Timestamp: 1}, {Value: 6, Timestamp: 2}}}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("pending parts", parts, got)
		}
	}
}

// Replayed tail records were already admitted by the old receiver. They must
// survive quota pressure and failed writes, including metrics absent from the
// checkpoint, and keep that generation alive until all are confirmed.
func TestRecoveredInputWaitsForPersistence(t *testing.T) {
	c := New()
	if err := c.AttachPendingRecovery(pendingFixture(t)); err != nil {
		t.Fatal(err)
	}
	c.SetMaxSize(1)
	c.SetThrottle(func(*points.Points, bool) bool { return true })
	c.AddRecovered(points.OnePoint("metric", 9, 1))
	c.AddRecovered(points.OnePoint("tail.only", 10, 3))
	if got := c.Get("metric"); len(got) != 4 || got[3].Value != 9 {
		t.Fatalf("tail did not follow checkpoint history: %v", got)
	}
	if got := c.Get("tail.only"); len(got) != 1 || got[0].Value != 10 {
		t.Fatalf("previously admitted input was dropped: %v", got)
	}
	if c.PendingOutstanding() != 3 {
		t.Fatalf("tail-only metric was not tracked: %d", c.PendingOutstanding())
	}
	for _, name := range []string{"metric", "tail.only"} {
		p, ok := c.PopNotConfirmed(name)
		if !ok {
			t.Fatal("missing replay", name)
		}
		c.Requeue(p)
		if err := c.FinishPendingRecovery(); err == nil {
			t.Fatal("retired source after failed persistence")
		}
		p, ok = c.PopNotConfirmed(name)
		if !ok {
			t.Fatal("missing retry", name)
		}
		c.Confirm(p)
	}
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	p, ok := c.PopNotConfirmed("other")
	if !ok {
		t.Fatal("missing checkpoint metric")
	}
	c.Confirm(p)
	if err := c.FinishPendingRecovery(); err != nil {
		t.Fatal(err)
	}
}
