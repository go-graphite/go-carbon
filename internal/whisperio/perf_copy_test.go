package whisperio

import (
	"math"
	"slices"
	"testing"
	"time"
	"unsafe"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// spec: A ranked overwrite of a full 128-slot copy group needs 0 per-slot winner tables.
func TestPerfRankedSpliceOverwrite(t *testing.T) {
	retention := store.Retention{Step: 1, Count: 256}
	donor := spliceFragment{first: 256, count: 128}
	target := spliceFragment{first: 256, count: 128, priority: 2}
	var group spliceOwnerChunk
	group.add(&donor, 0, 0, 128, 1, retention, 0)
	if !group.add(&target, 0, 0, 128, 1, retention, 0) || group.fragment != &target || group.owners != nil {
		t.Fatal("the higher-ranked full interval did not replace the donor without a winner table")
	}
}

// spec: A conflicting copy group retains at most 2 KiB for its 128 slot winners.
func TestPerfSpliceWinnerScratch(t *testing.T) {
	retention := store.Retention{Step: 1, Count: 256}
	donor := spliceFragment{first: 256, count: 128}
	target := spliceFragment{first: 257, count: 64, priority: 2}
	var group spliceOwnerChunk
	group.add(&donor, 0, 0, 128, 1, retention, 0)
	if !group.add(&target, 1, 0, 64, 1, retention, 0) || group.owners == nil || group.owners[1].fragment != &target {
		t.Fatal("partial overlap did not use the bounded slot table")
	}
	if size := unsafe.Sizeof(*group.owners); size > 2<<10 {
		t.Fatalf("winner table retains %d bytes, want at most 2 KiB", size)
	}
}

func perfClassicImage(t *testing.T) (mapContinuationIO, store.Snapshot, func() time.Time) {
	t.Helper()
	const slots, now = 1024, 1_700_000_000
	retention := store.Retention{Step: 1, Count: slots}
	archive := store.Archive{Retention: retention, Points: make([]store.Point, slots)}
	for index := range archive.Points {
		archive.Points[index] = store.Point{Timestamp: now - slots + int64(index), Value: float64(index)}
	}
	snapshot := store.Snapshot{
		Metadata: store.Metadata{MetricConfig: store.MetricConfig{Name: "dense.classic", Retentions: []store.Retention{retention}, AggregationMethod: store.Last}},
		Archives: []store.Archive{archive},
	}
	clock := func() time.Time { return time.Unix(now, 0) }
	kv := mapContinuationIO{}
	if err := (&ContinuationCodec{}).RestoreArchives(t.Context(), kv, snapshot, clock); err != nil {
		t.Fatal(err)
	}
	return kv, snapshot, clock
}

// spec: Merging one missing point into the dense classic target decodes at most 2 target point groups.
func TestPerfClassicTargetMergeGroups(t *testing.T) {
	_, want, clock := perfClassicImage(t)
	kv := mapContinuationIO{}
	const hole = 513
	target := want
	target.Archives = []store.Archive{{Retention: want.Archives[0].Retention, Points: slices.Delete(slices.Clone(want.Archives[0].Points), hole, hole+1)}}
	donor := want
	donor.Archives = []store.Archive{{Retention: want.Archives[0].Retention, Points: want.Archives[0].Points[hole : hole+2]}}
	codec := &ContinuationCodec{}
	if err := codec.RestoreArchives(t.Context(), kv, target, clock); err != nil {
		t.Fatal(err)
	}
	compressed := combineMemoryStore(t, clock, false)
	name := donor.Metadata.Name
	if _, err := compressed.Create(t.Context(), donor.Metadata.MetricConfig); err != nil {
		t.Fatal(err)
	}
	if err := compressed.UpdateMany(t.Context(), name, donor.Archives[0].Points); err != nil {
		t.Fatal(err)
	}
	records, err := compressed.ExportTransfer(t.Context(), []string{name})
	if err != nil {
		t.Fatal(err)
	}
	incoming, dst := mapContinuationIO{}, mapContinuationIO{}
	for _, entry := range records[0].Keys {
		incoming[string(entry.Key)] = entry.Value
		dst[string(entry.Key)] = entry.Value
	}
	counted := &windowCountingIO{mapContinuationIO: kv}
	reason, classic, err := codec.MergeArchives(t.Context(), incoming, counted, dst, want, donor, target, clock)
	if err != nil || reason != "" || !classic {
		t.Fatalf("classic target merge: classic=%t reason=%q err=%v", classic, reason, err)
	}
	if counted.groups > 2 {
		t.Fatalf("decoded %d target point groups, want at most 2", counted.groups)
	}
	got, err := codec.Snapshot(t.Context(), dst, want.Metadata, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EqualSnapshots(want, got); err != nil {
		t.Fatal(err)
	}
}

// spec: A 2-point indexed native window reads at most 2 classic point groups and patches only 1 group for a single correction.
func TestPerfNativeWindowSeekAndPatch(t *testing.T) {
	_, snapshot, clock := perfClassicImage(t)
	counted := &windowCountingIO{mapContinuationIO: mapContinuationIO{}, revision: 7}
	snapshot.Metadata.Revision = counted.revision
	codec := &ContinuationCodec{}
	points := snapshot.Archives[0].Points
	points[513].Value = math.Inf(1)
	if err := codec.RestoreArchives(t.Context(), counted, snapshot, clock); err != nil {
		t.Fatal(err)
	}
	counted.groups, counted.visited = 0, 0
	window := store.NativeWindow{From: points[513].Timestamp, Until: points[515].Timestamp}
	selected, _, err := codec.NativeWindowSnapshot(t.Context(), counted, snapshot.Metadata, clock, window)
	if err != nil || len(selected.Archives) != 1 || len(selected.Archives[0].Points) != 2 {
		t.Fatalf("read the wrong window: %v (%v)", selected.Archives, err)
	}
	if reads := counted.groups + counted.visited; reads == 0 || reads > 2 {
		t.Fatalf("2-point window read %d groups, want 1 or 2", reads)
	}
	selected.Archives[0].Points = selected.Archives[0].Points[:1]
	selected.Archives[0].Points[0].Value = 42
	writes, _, handled, err := codec.PlanNativeWindowPatch(t.Context(), counted, selected, clock, window)
	if err != nil || !handled {
		t.Fatalf("window patch was not planned: %v", err)
	}
	groups := 0
	for _, write := range writes {
		if len(write.Key) == 20 && write.Key[9] == 'p' {
			groups++
		}
	}
	if groups != 1 {
		t.Fatalf("window patch rewrites %d groups, want 1", groups)
	}
}

// spec: A native union of 2 overlapping classic inputs copies at least 1 encoded block and materializes 0 point groups.
func TestPerfNativeUnionCopiesEncodedGroups(t *testing.T) {
	donor, snapshot, clock := perfClassicImage(t)
	target := mapContinuationIO{}
	snapshot.Archives[0].Points[513].Value = -1
	codec := &ContinuationCodec{}
	if err := codec.RestoreArchives(t.Context(), target, snapshot, clock); err != nil {
		t.Fatal(err)
	}
	keys, class, handled, err := codec.CombineNative(t.Context(), donor, target, snapshot.Metadata, clock)
	if err != nil || !handled || class.IntersectingArchives != 1 || class.CopiedBlocks == 0 || class.CombinedBlocks != 0 {
		t.Fatalf("overlapping native union did not copy encoded groups: handled=%t class=%+v err=%v", handled, class, err)
	}
	combined := mapContinuationIO{}
	for _, key := range keys {
		combined[string(key.Key)] = key.Value
	}
	got, err := codec.Snapshot(t.Context(), combined, snapshot.Metadata, clock)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EqualSnapshots(snapshot, got); err != nil {
		t.Fatal(err)
	}
}

// spec: Native copy validation keeps a 5-point classic tail as 1 encoded run with 0 reconstructed points.
func TestPerfNativeClassicEncodedTail(t *testing.T) {
	_, snapshot, clock := perfClassicImage(t)
	const tailStart, tailCount = 128, 5
	points := snapshot.Archives[0].Points
	snapshot.Archives[0].Points = points[:tailStart+tailCount]
	kv := mapContinuationIO{}
	codec := &ContinuationCodec{}
	if err := codec.RestoreArchives(t.Context(), kv, snapshot, clock); err != nil {
		t.Fatal(err)
	}
	fragments, handled, err := codec.nativeFragments(t.Context(), kv, snapshot.Metadata, clock, 0)
	if err != nil || !handled || len(fragments) != 1 || len(fragments[0]) != 2 {
		t.Fatalf("native validation did not return 2 fragments: handled=%t err=%v", handled, err)
	}
	tail := fragments[0][1]
	if tail.first != points[tailStart].Timestamp || tail.count != tailCount || tail.irregular || tail.payload == nil {
		t.Fatalf("want one 5-point encoded run for the tail, got first=%d count=%d irregular=%t", tail.first, tail.count, tail.irregular)
	}
	if got := len(tail.payload.points); got != 0 {
		t.Fatalf("native validation retained %d decoded points, want 0", got)
	}
}
