package whisperio

import (
	"bytes"
	"reflect"
	"testing"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// spec: The buffered classic snapshot reader probes each physical point group 1 time across adjacent reads within that group.
func TestPerfSnapshotReusesDecodedGroup(t *testing.T) {
	file, want := snapshotGroupFixture(t, false, false, false)
	view := &snapshotProbeKV{ContinuationIO: file.fs.kv, gets: map[string]int{}, probes: map[string]int{}}
	file.fs.kv, file.fs.prober, file.fs.snapshotReads = view, view, true
	archive := file.data.layout.Archives[0]
	for _, slot := range []int{5, 6, 7, 128, 129, 130} {
		offset := archive.Offset + slot*12
		var raw [12]byte
		if n, err := file.ReadAt(raw[:], int64(offset)); err != nil || n != len(raw) || !bytes.Equal(raw[:], want[offset:offset+n]) {
			t.Fatalf("slot %d did not match the byte reader: n=%d err=%v", slot, n, err)
		}
	}
	for _, group := range []int{0, 1} {
		key := string(continuationBodyKey(file.data.id, 'p', 0, 0, group))
		if view.probes[key] != 1 || view.gets[key] != 0 {
			t.Fatalf("group %d used %d probes and %d gets, want 1 probe", group, view.probes[key], view.gets[key])
		}
	}
}

// spec: A dense classic snapshot of 1,024 slots allocates fewer objects than the byte reader across its 8 point groups.
func TestPerfClassicSnapshotAllocations(t *testing.T) {
	kv, want, clock := perfClassicImage(t)
	measure := func(codec *ContinuationCodec) float64 {
		return testing.AllocsPerRun(10, func() {
			got, err := codec.Snapshot(t.Context(), kv, want.Metadata, clock)
			if err != nil || len(got.Archives) != 1 || len(got.Archives[0].Points) != 1024 {
				t.Fatalf("snapshot did not read 1,024 slots: %v", err)
			}
		})
	}
	if typed, raw := measure(&ContinuationCodec{}), measure(&ContinuationCodec{keepClassicSnapshotReads: true}); !raceDetector && typed >= raw {
		t.Fatalf("typed snapshot allocates %g objects, byte reader allocates %g", typed, raw)
	}
}

// spec: A released snapshot lease retains at most 16 MiB of point buffers across its archives.
func TestPerfSnapshotLeaseResidency(t *testing.T) {
	const limit = 1 << 20
	scratch := &snapshotScratch{archives: [][]store.Point{make([]store.Point, limit/2), make([]store.Point, limit/2+1)}}
	scratch.release()
	if first, second := cap(scratch.archives[0]), cap(scratch.archives[1]); first != limit/2 || second != 0 {
		t.Fatalf("released lease retained capacities %d and %d, want %d and 0", first, second, limit/2)
	}
}

// spec: A 256-slot classic fetch allocates fewer objects than reconstructing 3,072 bytes of slot data.
func TestPerfClassicFetchAllocations(t *testing.T) {
	kv, snapshot, clock := perfClassicImage(t)
	ctx := t.Context()
	until := int(clock().Unix()) - 1
	from := until - 256
	codec := &ContinuationCodec{}
	got, err := codec.Fetch(ctx, kv, snapshot.Metadata, from, until, clock)
	if err != nil || got == nil || len(got.Values) != 256 {
		t.Fatalf("fetch did not return 256 slots: %v", err)
	}
	readBytes := func() *store.Series {
		fs := newContinuationFiles(kv, true)
		file, err := whisper.OpenWithOptions(fs.main(), continuationOptions(fs, clock))
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		want, err := file.Fetch(from, until)
		if err != nil || want == nil {
			t.Fatalf("byte reader did not return a series: %v", err)
		}
		return &store.Series{Metadata: snapshot.Metadata, FromTime: want.FromTime(), UntilTime: want.UntilTime(), Step: want.Step(), Values: want.Values()}
	}
	if want := readBytes(); !reflect.DeepEqual(want, got) {
		t.Fatal("byte reader did not match typed fetch")
	}
	var series *store.Series
	raw := testing.AllocsPerRun(10, func() {
		series = readBytes()
	})
	typed := testing.AllocsPerRun(10, func() {
		series, err = codec.Fetch(ctx, kv, snapshot.Metadata, from, until, clock)
		if err != nil {
			t.Fatal(err)
		}
	})
	if series == nil {
		t.Fatal("typed reader did not return a series")
	}
	// The race build adds its own allocations to both readers; the plain pass checks the margin.
	if !raceDetector && typed >= raw {
		t.Fatalf("typed fetch allocates %g objects, byte reader allocates %g", typed, raw)
	}
}

// spec: The 50,400-slot classic re-anchor fixture with 30,000 live points writes at most 4 point groups.
func TestPerfClassicReanchorMovedGroups(t *testing.T) {
	retention := store.Retention{Step: 60, Count: 50400}
	kv, _ := placedClassicImage(t, []store.Retention{retention}, []map[int]store.Point{prodShapedClassicSlots(retention, 20000, 30000)})
	writes := newContinuationOverlay(kv)
	if _, err := reanchorClassicArchive(t.Context(), writes, 0); err != nil {
		t.Fatal(err)
	}
	groups := 0
	for key := range writes.values {
		if len(key) == 20 && key[9] == 'p' {
			groups++
		}
	}
	if groups == 0 || groups > 4 {
		t.Fatalf("re-anchor wrote %d point groups, want 1 to 4", groups)
	}
}

type perfMutationReads struct {
	*memoryMutationIO
	baseline *windowCountingIO
}

func (view *perfMutationReads) MutationBaseline() (store.ContinuationIO, func()) {
	return view.baseline, func() {}
}

func (view *perfMutationReads) MutationWindows() []store.MutationRange {
	return []store.MutationRange{{From: 1_700_000_000 - 1024, Until: 1_700_000_000}}
}

// spec: A classic mutation proof for a single correction in a dense 1,024-slot archive reads fewer than 8 point groups.
func TestPerfClassicMutationTouchedGroups(t *testing.T) {
	kv, snapshot, clock := perfClassicImage(t)
	baseline := &windowCountingIO{mapContinuationIO: kv}
	recorder := &memoryMutationIO{mapContinuationIO: cloneMutationMap(kv)}
	view := &perfMutationReads{baseline: baseline, memoryMutationIO: recorder}
	input := store.Point{Timestamp: clock().Unix() - 256, Value: -1}
	if err := (&ContinuationCodec{}).Update(t.Context(), view, snapshot.Metadata, []store.Point{input}, -1, clock, nil); err != nil {
		t.Fatal(err)
	}
	if !recorder.complete || len(recorder.ranges) == 0 {
		t.Fatalf("correction did not complete a point proof: %+v", recorder.ranges)
	}
	for _, changed := range recorder.ranges {
		if changed.From != input.Timestamp || changed.Until != input.Timestamp+1 {
			t.Fatalf("proof recorded an unrelated change: %+v", changed)
		}
	}
	if reads := baseline.groups + baseline.visited; reads >= 8 {
		t.Fatalf("proof read %d baseline groups, want fewer than 8", reads)
	}
}
