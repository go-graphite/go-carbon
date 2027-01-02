package whisperio

import (
	"runtime"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// spec: Fetching a dense 1,024-slot classic archive uses 1 group range scan.
func TestPerfClassicRangeScan(t *testing.T) {
	codec, data, meta, until := perfClassicReadFixture(t, 1024)
	clock := func() time.Time { return time.Unix(until, 0) }
	view := &classicRangeIO{ContinuationIO: data}
	series, err := codec.Fetch(t.Context(), view, meta, int(until)-1024, int(until), clock)
	if err != nil || series == nil || len(series.Values) != 1024 {
		t.Fatalf("could not read the full classic fixture: %v", err)
	}
	for offset, value := range series.Values {
		if value != float64(offset) {
			t.Fatalf("classic slot %d = %g, want %d", offset, value, offset)
		}
	}
	if view.scans != 1 {
		t.Fatalf("classic group range scans = %d, want 1", view.scans)
	}
}

func perfClassicReadFixture(t *testing.T, slots int) (*ContinuationCodec, mapContinuationIO, store.Metadata, int64) {
	t.Helper()
	const until = 1_700_000_000
	retention := store.Retention{Step: 1, Count: 2 * slots}
	meta := store.Metadata{MetricConfig: store.MetricConfig{Name: "dense.classic", Retentions: []store.Retention{retention}, AggregationMethod: store.Last}}
	archive := store.Archive{Retention: retention, Points: make([]store.Point, slots)}
	for offset := range slots {
		archive.Points[offset] = store.Point{Timestamp: until - int64(slots) + 1 + int64(offset), Value: float64(offset)}
	}
	clock := func() time.Time { return time.Unix(until, 0) }
	codec := &ContinuationCodec{}
	data := mapContinuationIO{}
	if err := codec.RestoreArchives(t.Context(), data, store.Snapshot{Metadata: meta, Archives: []store.Archive{archive}}, clock); err != nil {
		t.Fatal(err)
	}
	return codec, data, meta, until
}

// spec: A point-read scan of 4 immutable classic groups reuses 1 decoded group buffer.
func TestPerfClassicReadScratch(t *testing.T) {
	const slots = 4 * 128
	_, data, _, until := perfClassicReadFixture(t, slots)
	clock := func() time.Time { return time.Unix(until, 0) }
	fs := newContinuationFiles(data, true).withClock(clock)
	reader, err := whisper.OpenWithOptions(fs.main(), continuationOptions(fs, clock))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	file := reader.StorageFile().(*continuationFile)
	var buffer *classicSnapshotGroup
	groups := map[int]bool{}
	seen := 0
	err = visitClassicWindow(t.Context(), file, 0, int(until)-slots+1, int(until)+1, func(_ int, value float64) {
		if file.snapshotGroup == nil || (buffer != nil && buffer != file.snapshotGroup) {
			t.Fatal("point read did not reuse its group decode buffer")
		}
		buffer = file.snapshotGroup
		groups[buffer.index] = true
		if value != float64(seen) {
			t.Fatalf("point %d = %g", seen, value)
		}
		seen++
	})
	if err != nil || len(groups) != 4 || seen != slots {
		t.Fatalf("visited %d groups and %d points: %v", len(groups), seen, err)
	}
}

// spec: Summing a sparse compressed archive with 100,000 slots allocates less than 512 KiB on the Go heap.
func TestPerfSparseCompressedSumHeap(t *testing.T) {
	const now, slots = 1_700_000_000, 100_000
	clock := func() time.Time { return time.Unix(now, 0) }
	codec := &ContinuationCodec{}
	data := mapContinuationIO{}
	meta := store.Metadata{MetricConfig: store.MetricConfig{Name: "sparse.sum", Retentions: []store.Retention{{Step: 1, Count: slots}}, AggregationMethod: store.Last}}
	if err := codec.Create(t.Context(), data, meta, clock); err != nil {
		t.Fatal(err)
	}
	input := []store.Point{{Timestamp: now - 99_000, Value: 1}, {Timestamp: now - 55_000, Value: 2}, {Timestamp: now - 1000, Value: 3}}
	if err := codec.Update(t.Context(), data, meta, input, -1, clock, nil); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := codec.SumDigest(t.Context(), data, meta, 0, 0, clock)
	runtime.ReadMemStats(&after)
	if err != nil || len(got) != 1 || got[0].Count != 3 {
		t.Fatalf("compressed sum = %v, %v", got, err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 512<<10 {
		t.Fatalf("compressed sum allocated %d bytes, want less than 512 KiB", allocated)
	}
}

type classicUpdateReads struct {
	mapContinuationIO
	gets int
}

func (view *classicUpdateReads) Get(key []byte) ([]byte, error) {
	view.gets++
	return view.mapContinuationIO.Get(key)
}

func (view *classicUpdateReads) Probe(key []byte) ([]byte, error) {
	return view.mapContinuationIO.Get(key)
}

// spec: A classic rollup update saves at least 1 fresh lookup by reusing group probes.
func TestPerfClassicUpdateGroupReads(t *testing.T) {
	meta, seed, base := tailClassicSeed(t, store.Average, .5)
	clock := func() time.Time { return time.Unix(base+601, 0) }
	input := []store.Point{{Timestamp: base + 540, Value: 10}, {Timestamp: base + 600, Value: 20}}
	previous := &classicUpdateReads{mapContinuationIO: seed}
	_, seed, _ = tailClassicSeed(t, store.Average, .5)
	current := &classicUpdateReads{mapContinuationIO: seed}
	for _, mode := range []struct {
		codec ContinuationCodec
		view  *classicUpdateReads
	}{
		{codec: ContinuationCodec{keepClassicGroupGets: true}, view: previous},
		{view: current},
	} {
		if err := mode.codec.Update(t.Context(), mode.view, meta, input, -1, clock, nil); err != nil {
			t.Fatal(err)
		}
	}
	if current.gets >= previous.gets {
		t.Fatalf("classic update issued %d fresh lookups, want fewer than the previous %d", current.gets, previous.gets)
	}
	if err := sameKV(previous.mapContinuationIO, current.mapContinuationIO); err != nil {
		t.Fatal(err)
	}
}

// spec: A warm continuation scratch arena for up to 64 decoded blocks and 2 manifests makes 0 heap allocations per attempt.
func TestPerfContinuationUpdateScratch(t *testing.T) {
	scratch := new(continuationUpdateScratch)
	var blocks [64]*store.PointBlock
	var manifests [2]*continuationFileData
	allocations := testing.AllocsPerRun(20, func() {
		scratch.blocksUsed, scratch.manifestsUsed = 0, 0
		for index := range blocks {
			blocks[index] = scratch.emptyPointBlock()
		}
		for index := range manifests {
			manifests[index] = scratch.manifest()
		}
	})
	if allocations != 0 {
		t.Fatalf("warm continuation scratch allocated %g objects per attempt, want 0", allocations)
	}
	if blocks[0] == blocks[63] || manifests[0] == manifests[1] {
		t.Fatal("distinct scratch slots alias")
	}
}
