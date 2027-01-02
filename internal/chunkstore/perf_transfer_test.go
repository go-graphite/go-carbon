package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

type perfNaNMergeCodec struct {
	transferSnapshotCodec
	snapshotRestored bool
	appendCalls      int
	drop             func() error
}

func (codec *perfNaNMergeCodec) Create(_ context.Context, kv ContinuationIO, _ Metadata, _ func() time.Time) error {
	return kv.Set([]byte("payload"), binary.BigEndian.AppendUint64(nil, math.Float64bits(5)))
}

func (codec *perfNaNMergeCodec) Snapshot(ctx context.Context, kv ContinuationIO, meta Metadata, clock func() time.Time) (Snapshot, error) {
	if codec.snapshotRestored {
		return Snapshot{Metadata: meta, Archives: []Archive{{Retention: meta.Retentions[0], Points: []Point{{Timestamp: clock().Unix(), Value: 5}}}}}, nil
	}
	return codec.transferSnapshotCodec.Snapshot(ctx, kv, meta, clock)
}

func (codec *perfNaNMergeCodec) RestoreArchives(_ context.Context, _ ContinuationIO, _ Snapshot, _ func() time.Time) error {
	codec.snapshotRestored = true
	return nil
}

func (codec *perfNaNMergeCodec) MergeArchives(_ context.Context, _, _, _ ContinuationIO, _, _, _ Snapshot, _ func() time.Time) (string, bool, error) {
	codec.appendCalls++
	return TransferMergeFallbackVerify, false, nil
}

func (codec *perfNaNMergeCodec) Drop(_ context.Context, _ ContinuationIO) error {
	if codec.drop != nil {
		return codec.drop()
	}
	return nil
}

// spec: Replacing 1 imported generation collects retirement keys outside the writer stripe and publishes their deletes with the new catalog in 1 batch.
func TestPerfTransferRetirementOutsideStripe(t *testing.T) {
	codec := &perfNaNMergeCodec{}
	store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, Continuation: codec, Now: func() time.Time { return time.Unix(1800000000, 0) }})
	defer closeTestStore(t, store)
	metric := createTestMetric(t, store, "retire.generation")
	records, err := store.ExportTransfer(t.Context(), []string{metric.Name})
	if err != nil {
		t.Fatal(err)
	}
	stripe := &store.metricMu[store.metricStripe(metric.Name)]
	drops := 0
	codec.drop = func() error {
		if !stripe.TryLock() {
			return errors.New("collecting retirement keys held the writer stripe")
		}
		stripe.Unlock()
		drops++
		return nil
	}
	replacement := metric
	replacement.ID, err = store.reserveFileMetricIDs(1)
	if err != nil {
		t.Fatal(err)
	}
	view, err := store.newTransferView()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	prepared, err := store.prepareTransfer(t.Context(), records, []Metadata{replacement}, view)
	if err != nil || drops != 1 {
		t.Fatalf("retirement calls = %d: %v", drops, err)
	}
	defer prepared.batch.Close()
	oldHistory := store.newContinuationIO(t.Context(), view, nil, metric).key([]byte("payload"))
	_, closer, err := view.Get(oldHistory)
	if err != nil {
		t.Fatalf("old history fixture: %v", err)
	}
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}
	catalog, err := metadataFrom(prepared.batch, replacement.Name)
	if err != nil || catalog.ID != replacement.ID {
		t.Fatalf("prepared catalog ID = %d: %v", catalog.ID, err)
	}
	_, closer, err = prepared.batch.Get(oldHistory)
	if closer != nil {
		_ = closer.Close()
	}
	if !errors.Is(err, pebble.ErrNotFound) || transferPrivateKey(oldHistory, map[uint64]uint64{replacement.ID: replacement.Generation}) {
		t.Fatalf("old history delete is not in the final catalog batch: %v", err)
	}
}

// spec: A transfer union which drops 1 NaN point bypasses the append merge with the NaN fallback reason.
func TestPerfTransferNaNFallback(t *testing.T) {
	codec := &perfNaNMergeCodec{}
	store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, Continuation: codec, Now: func() time.Time { return time.Unix(1800000000, 0) }})
	defer closeTestStore(t, store)
	metric := createTestMetric(t, store, "merge.nan")
	records, err := store.ExportTransfer(t.Context(), []string{metric.Name})
	if err != nil || len(records) != 1 || len(records[0].Keys) != 1 {
		t.Fatalf("fixture: %+v, %v", records, err)
	}
	records[0].Keys[0].Value = binary.BigEndian.AppendUint64(nil, math.Float64bits(math.NaN()))
	if _, err := store.ImportTransfer(t.Context(), records); err != nil {
		t.Fatal(err)
	}
	_, _, fallbacks := store.transferMergeStats.snapshot()
	if codec.appendCalls != 0 || fallbacks[TransferMergeFallbackNaN] != 1 {
		t.Fatalf("append calls = %d, fallbacks = %v", codec.appendCalls, fallbacks)
	}
}

type perfSidecarProbe struct {
	ContinuationCodec
	reads, writes int
}

func (probe *perfSidecarProbe) InspectSidecar(kv ContinuationIO) (SidecarSummary, error) {
	probe.writes++
	return SidecarSummary{}, kv.Set(SidecarSummaryKey, nil)
}

func (probe *perfSidecarProbe) ReadSidecar(kv ContinuationIO) (SidecarSummary, error) {
	probe.reads++
	_, err := kv.Get([]byte("physical"))
	return SidecarSummary{Present: true, Points: 1}, err
}

// spec: A missing native sidecar summary is discovered with 1 in-memory codec call and 0 writes for the probe itself.
func TestPerfNativeSidecarSummaryProbe(t *testing.T) {
	probe := &perfSidecarProbe{}
	store := &Store{continuation: probe}
	got, err := store.nativeSidecarSummary(TransferMetric{Keys: []RelayoutKV{{Key: []byte("physical")}}})
	if err != nil || got.Points != 1 || probe.reads != 1 || probe.writes != 0 {
		t.Fatalf("summary = %+v, reads = %d, writes = %d: %v", got, probe.reads, probe.writes, err)
	}
}

// spec: A full 65536-slot circular retention reuses 8 KiB of bitmap scratch with 0 warm allocations and at most 32 KiB cold.
func TestPerfTransferRetentionBitmap(t *testing.T) {
	const slots = 65536
	retention := Retention{Step: 1, Count: slots}
	points := make([]Point, 2*slots)
	for index := range points {
		points[index].Timestamp = int64(index)
	}
	bitmap := transferBitmapPool.Get().(*[transferBitmapSlots / 64]uint64)
	transferBitmapPool.Put(bitmap)
	if size := len(bitmap) * 8; size != 8<<10 {
		t.Fatalf("bitmap uses %d bytes", size)
	}
	work := make([]Point, len(points))
	retain := func() {
		copy(work, points)
		kept := retainTransferSlots(work, retention)
		if len(kept) != slots || kept[0].Timestamp != slots {
			t.Fatal("did not retain the newest owner of every slot")
		}
	}
	if allocated := leastColdBytes(retain); allocated > 32<<10 {
		t.Fatalf("cold retention allocated %d bytes", allocated)
	}
	if allocations := leastAllocsPerRun(10, retain); allocations != 0 {
		t.Fatalf("retention allocated %g times", allocations)
	}
}

// spec: Preparing a transfer view adds 0 Pebble snapshots, even while an existing snapshot is live.
func TestPerfTransferViewDoesNotRegisterSnapshot(t *testing.T) {
	store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem()})
	defer closeTestStore(t, store)
	store.StopBackground()
	snapshot := store.db.NewSnapshot()
	defer snapshot.Close()
	before := store.db.Metrics().Snapshots.Count
	view, err := store.newTransferView()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if count := store.db.Metrics().Snapshots.Count; count != before || before != 1 {
		t.Fatalf("snapshots before transfer %d, during transfer %d; want 1 and 1", before, count)
	}
}

// spec: A transfer group with 1 busy stripe starts with partitioned preparation instead of first preparing the entire group.
func TestPerfBusyTransferSkipsGroupPreparation(t *testing.T) {
	fs := vfs.NewMem()
	source, _ := openTestStore(t, "/source", Options{fs: fs})
	defer closeTestStore(t, source)
	target, _ := openTestStore(t, "/target", Options{fs: fs})
	defer closeTestStore(t, target)
	names := []string{"split.alpha", "split.beta"}
	for _, name := range names {
		createTestMetric(t, source, name)
	}
	records, err := source.ExportTransfer(t.Context(), names)
	if err != nil {
		t.Fatal(err)
	}
	busy := &target.metricMu[target.metricStripe(names[0])]
	busy.Lock()
	defer busy.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var firstSplit uint64
	target.transferApplyTestHook = func() {
		firstSplit = target.TransferApplyStats().SplitGroups
		cancel()
	}
	if _, err := target.ImportTransfer(ctx, records); !errors.Is(err, context.Canceled) || firstSplit != 1 {
		t.Fatalf("first preparation split count = %d, import error = %v", firstSplit, err)
	}
}

// spec: Decoding a native continuation record does not allocate a temporary store; 1 small record costs at most 4 KiB of Go allocations.
func TestPerfNativeRecordDecodesWithoutStore(t *testing.T) {
	record := TransferMetric{
		Continuation: true,
		Config:       MetricConfig{Retentions: []Retention{{Step: 60, Count: 128}}},
		Keys:         []RelayoutKV{{Key: []byte("payload"), Value: make([]byte, 8)}},
	}
	decode := func() {
		if snapshot, err := TransferSnapshot(t.Context(), record, transferSnapshotCodec{}, time.Now); err != nil || len(snapshot.Archives) != 1 {
			t.Fatalf("snapshot has %d archives: %v", len(snapshot.Archives), err)
		}
	}
	decode()
	var before, after runtime.MemStats
	const repeats = 32
	runtime.ReadMemStats(&before)
	for range repeats {
		decode()
	}
	runtime.ReadMemStats(&after)
	if perRecord := (after.TotalAlloc - before.TotalAlloc) / repeats; perRecord > 4<<10 {
		t.Fatalf("allocated %d bytes per native record", perRecord)
	}
}

func perfRawTransfer(t *testing.T, write func(*bytes.Buffer, []TransferMetric) error) []byte {
	t.Helper()
	keys := make([]RelayoutKV, 128)
	for index := range keys {
		keys[index] = RelayoutKV{Key: binary.BigEndian.AppendUint16(nil, uint16(index)), Value: []byte("raw")}
	}
	var wire bytes.Buffer
	record := TransferMetric{Config: MetricConfig{Name: "raw.metric"}, Version: TransferVersion{Name: "raw.metric"}, Keys: keys}
	if err := write(&wire, []TransferMetric{record}); err != nil {
		t.Fatal(err)
	}
	return wire.Bytes()
}

// spec: Reading 128 raw keys from a native stream uses at most 20 heap allocations.
func TestPerfNativeStreamParserAllocations(t *testing.T) {
	wire := perfRawTransfer(t, func(buf *bytes.Buffer, records []TransferMetric) error { return WriteTransfer2(buf, records) })
	if allocations := leastAllocsPerRun(10, func() {
		stream, err := NewTransferStream(bytes.NewReader(wire))
		if err != nil {
			t.Fatal(err)
		}
		if record, err := stream.Next(); err != nil || len(record.Keys) != 128 {
			t.Fatalf("read %d keys: %v", len(record.Keys), err)
		}
		if _, _, err := stream.Finish(); err != nil {
			t.Fatal(err)
		}
	}); allocations > 20 {
		t.Fatalf("native stream allocated %g times", allocations)
	}
}

// spec: A length-delimited raw transfer of 128 keys decodes in at most 22 allocations.
func TestPerfRawTransferAllocations(t *testing.T) {
	wire := perfRawTransfer(t, func(buf *bytes.Buffer, records []TransferMetric) error { return WriteTransfer(buf, records) })
	if allocations := leastAllocsPerRun(10, func() {
		records, err := ReadTransferSize(bytes.NewReader(wire), int64(len(wire)), int64(len(wire)))
		if err != nil || len(records) != 1 || len(records[0].Keys) != 128 {
			t.Fatalf("invalid decoded records: %v", err)
		}
	}); allocations > 22 {
		t.Fatalf("raw transfer allocated %g times", allocations)
	}
}

// spec: A disjoint union of 4096 archive points uses 0 allocations with caller-provided output storage.
func TestPerfSortedArchiveUnionAllocations(t *testing.T) {
	const count = 4096
	retention := Retention{Step: 1, Count: count}
	source := Archive{Retention: retention, Points: make([]Point, count/2)}
	target := Archive{Retention: retention, Points: make([]Point, count/2)}
	for index := range source.Points {
		source.Points[index].Timestamp = int64(2*index + 1)
		target.Points[index].Timestamp = int64(2*index + 2)
	}
	output := make([]Point, 0, count)
	if allocations := leastAllocsPerRun(10, func() {
		merged, intersects, normalized, err := nativeArchiveUnionInto(source, target, output, true)
		if err != nil || intersects || normalized || len(merged) != count || merged[count-1].Timestamp != count {
			t.Fatalf("union len=%d intersects=%v normalized=%v: %v", len(merged), intersects, normalized, err)
		}
	}); allocations != 0 {
		t.Fatalf("sorted union allocated %g times", allocations)
	}
}

// leastAllocsPerRun repeats testing.AllocsPerRun and keeps the lowest average.
// The counter is process-wide, so Pebble compactions that earlier tests left
// running can add allocations to one measurement; they never remove any.
func leastAllocsPerRun(runs int, f func()) float64 {
	least := math.Inf(1)
	for range 5 {
		least = min(least, testing.AllocsPerRun(runs, f))
		if least == 0 {
			break
		}
	}
	return least
}

// leastColdBytes measures the heap bytes f allocates after two collections
// have emptied every sync.Pool, keeping the lowest of five attempts for the
// same reason.
func leastColdBytes(f func()) uint64 {
	least := uint64(math.MaxUint64)
	for range 5 {
		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		f()
		runtime.ReadMemStats(&after)
		least = min(least, after.TotalAlloc-before.TotalAlloc)
	}
	return least
}
