package inputlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

func TestArrivalMetadataIsReadableByLegacyStreamDecoder(t *testing.T) {
	enc, _ := zstd.NewWriter(nil)
	defer enc.Close()
	dec, _ := zstd.NewReader(nil)
	defer dec.Close()
	var s streamEncoder
	var w streamScratch
	s.begin(1)
	ref := NewStreamRef("exact.bits")
	ref.Arrival.Store(1790000000123456789)
	s.add(&w, ref.Entry(math.Float64frombits(0x7ff8000000000042), -9))
	s.add(&w, ref.Entry(math.Copysign(0, -1), 7))
	s.flush(&w, nil, func(raw []byte, n int) []byte {
		payload := appendArrivalFrame(enc.EncodeAll(raw, nil), binary.AppendVarint(nil, ref.Arrival.Load()))
		f := replayFrame{payload: payload, version: segmentV1, seq: 1, apply: true, h: frameHeader{codec: codecStream, rawLength: uint32(len(raw)), crc: crc32.Checksum(payload, castagnoli)}}
		plain, _, err := decompress(dec, f, nil)
		if err != nil {
			t.Fatal(err)
		}
		var legacy streamDecoder
		legacy.begin(1)
		var old, new []*points.Points
		if _, err := legacy.decode(plain, nil, nil, ownRecords(func(p *points.Points) { old = append(old, p) })); err != nil {
			t.Fatal("legacy reader rejected skippable metadata", err)
		}
		var next streamDecoder
		if _, _, err := decodeFrame(dec, f, nil, &next, func(p *points.Points) { new = append(new, p) }); err != nil {
			t.Fatal(err)
		}
		if len(old) != 1 || len(new) != 1 || new[0].FirstArrival != ref.Arrival.Load() {
			t.Fatal(old, new)
		}
		for i, p := range old[0].Data {
			q := new[0].Data[i]
			if p.Timestamp != q.Timestamp || math.Float64bits(p.Value) != math.Float64bits(q.Value) {
				t.Fatal("point bits changed")
			}
		}
		return nil
	})
}

func TestArrivalReplayAcrossSegmentVersions(t *testing.T) {
	dir := t.TempDir()
	const base = 1_790_000_000_812_345_678
	// The oldest nonzero arrival wins within a group, unless any arrival is
	// zero. Exercise both, alongside repeats, transitions and wrapped deltas.
	want := [][]*points.Points{
		{
			{Metric: "a", FirstArrival: base, Data: []points.Point{{Timestamp: 81, Value: math.NaN()}, {Timestamp: -14, Value: math.Copysign(0, -1)}}},
			{Metric: "b", FirstArrival: base, Data: []points.Point{{Timestamp: 93, Value: math.Inf(-1)}}},
			{Metric: "c", Data: []points.Point{{Timestamp: 94, Value: 3}, {Timestamp: 95, Value: 4}}},
			{Metric: "d", FirstArrival: math.MinInt64, Data: []points.Point{{Timestamp: 96, Value: 5}}},
		},
		{
			{Metric: "a", FirstArrival: base, Data: []points.Point{{Timestamp: 101, Value: 5}}},
			{Metric: "c", FirstArrival: base + 91, Data: []points.Point{{Timestamp: 102, Value: 6}}},
			{Metric: "d", FirstArrival: math.MaxInt64, Data: []points.Point{{Timestamp: 103, Value: 7}}},
			{Metric: "e", FirstArrival: math.MaxInt64, Data: []points.Point{{Timestamp: 104, Value: 8}}},
		},
		{
			{Metric: "a", FirstArrival: base, Data: []points.Point{{Timestamp: 110, Value: 8}}},
			{Metric: "e", FirstArrival: math.MaxInt64, Data: []points.Point{{Timestamp: 111, Value: 9}}},
		},
	}
	var batches [][]Entry
	for i, frame := range want {
		var batch []Entry
		for _, group := range frame {
			for j, p := range group.Data {
				ref := NewStreamRef(group.Metric)
				at := group.FirstArrival
				if i == 0 && j == 0 && len(group.Data) > 1 {
					at = base + 73
				}
				ref.Arrival.Store(at)
				batch = append(batch, ref.Entry(p.Value, p.Timestamp))
			}
		}
		batches = append(batches, batch)
	}

	legacy := writeLegacyArrivalSegment(t, batches, want)
	if err := os.WriteFile(filepath.Join(dir, "0000000000000001.log"), legacy, 0600); err != nil {
		t.Fatal(err)
	}
	checkSegmentArrivals(t, bytes.NewReader(legacy), int64(len(legacy)), segmentV1, want)

	l, err := Open(dir, withTestDefaults(Options{CompactArrival: true}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Kill)
	checkJournalArrivals(t, l, want)
	src := newFakeSource()
	l.Start(src, testShards)
	for _, batch := range batches {
		src.mu.Lock()
		src.shards[0] = slices.Clone(batch)
		src.mu.Unlock()
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	path, end := l.active.path, l.active.end
	l.Kill()

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	checkSegmentArrivals(t, f, end, segmentV2, want)
	var inspected []*points.Points
	if _, err := Inspect(t.Context(), io.NewSectionReader(f, 0, end), inspectionLimits(), func(p *points.Points) error {
		inspected = append(inspected, p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkArrivalRecords(t, inspected, slices.Concat(want...))

	// The v1 directory scanner attempts this same open on every .spare file
	// before recycling any segment, including a version it cannot parse.
	guard := filepath.Join(dir, downgradeGuard)
	if target, err := os.Readlink(guard); err != nil || target != "." {
		t.Fatalf("downgrade guard target %q, %v", target, err)
	}
	if old, err := os.OpenFile(guard, os.O_RDWR, 0); err == nil {
		_ = old.Close()
		t.Fatal("downgrade guard would allow a legacy scanner to recycle the new segment")
	}
	// Store copies install segment bytes without the source directory's guard.
	if err := os.Remove(guard); err != nil {
		t.Fatal(err)
	}
	mixed, err := Open(dir, withTestDefaults(Options{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mixed.Kill)
	if target, err := os.Readlink(guard); err != nil || target != "." {
		t.Fatalf("restored guard target %q, %v", target, err)
	}
	checkJournalArrivals(t, mixed, slices.Concat(want, want))

	// Damage only the last compact arrival footer. The payload CRC must
	// discard that frame, leaving complete preceding frames replayable.
	mixed.Kill()
	corrupt, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = corrupt.WriteAt([]byte{0xff}, end-1)
	if err := errors.Join(err, corrupt.Close()); err != nil {
		t.Fatal(err)
	}
	mixed, err = Open(dir, withTestDefaults(Options{}))
	if err != nil {
		t.Fatal(err)
	}
	defer mixed.Kill()
	var got []*points.Points
	stats, err := mixed.Replay(func(p *points.Points) { got = append(got, p) })
	if err != nil || stats.Corrupt != 1 {
		t.Fatalf("corrupt-tail replay %+v, %v", stats, err)
	}
	checkArrivalRecords(t, got, slices.Concat(slices.Concat(want, want[:2])...))
}

// spec: The input log writes version 1 by default and version 2 only when compact arrivals are enabled.
func TestPerfCompactArrivalRollback(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	compact, err := Open(dir, withTestDefaults(Options{CompactArrival: true}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(compact.Kill)
	// Leave room for a retired v1 spare whose obsolete value predates the
	// current v2 replay boundary.
	compact.nextSeq = 2
	compact.Start(src, testShards)
	want := []*points.Points{
		{Metric: "a", FirstArrival: 1_790_000_000_812_345_678, Data: []points.Point{{Timestamp: 81, Value: math.Copysign(0, -1)}}},
		{Metric: "b", Data: []points.Point{{Timestamp: 93, Value: math.Float64frombits(0x7ff8000000000042)}}},
	}
	appendJournalGroups(t, compact, src, want...)
	if m := compact.Metrics(); m.WriteVersion != 2 || m.V2Segments != 1 {
		t.Fatalf("compact writer gauges: version=%d segments=%d", m.WriteVersion, m.V2Segments)
	}
	path := compact.active.path
	compact.Kill()
	if err := os.Rename(path, filepath.Join(dir, "0000000000000002.spare")); err != nil {
		t.Fatal(err)
	}
	old := points.OnePoint("a", 1, 81)
	stale := writeLegacyArrivalSegment(t, [][]Entry{{NewStreamRef("a").Entry(1, 81)}}, [][]*points.Points{{old}})
	if err := os.WriteFile(filepath.Join(dir, "0000000000000001.spare"), stale, 0600); err != nil {
		t.Fatal(err)
	}

	openOff := func() *Log {
		t.Helper()
		l, err := Open(dir, withTestDefaults(Options{}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(l.Kill)
		return l
	}
	src = newFakeSource()
	draining := openOff()
	checkJournalArrivals(t, draining, [][]*points.Points{want})
	draining.Start(src, testShards)
	if err := draining.Sync(); err != nil {
		t.Fatal(err)
	}
	if m := draining.Metrics(); m.WriteVersion != 1 || m.V2Segments != 1 {
		t.Fatalf("unpersisted replay gauges: version=%d segments=%d", m.WriteVersion, m.V2Segments)
	}
	draining.Kill()

	// A second interruption before persistence still replays identical bits
	// and arrival origins. With persistence confirmed, no new input is needed
	// to retire the compact journal and the guard.
	draining = openOff()
	checkJournalArrivals(t, draining, [][]*points.Points{want})
	draining.Start(src, testShards)
	guard := filepath.Join(dir, downgradeGuard)
	if err := os.Remove(guard); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(guard, nil, 0600); err != nil {
		t.Fatal(err)
	}
	src.setLow(1, false)
	if err := draining.Sync(); err == nil || draining.Metrics().V2Segments != 1 {
		t.Fatalf("guard failure should block rollback, sync error %v, segments %d", err, draining.Metrics().V2Segments)
	}
	if err := os.Remove(guard); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", guard); err != nil {
		t.Fatal(err)
	}
	if err := draining.Sync(); err != nil || draining.Metrics().V2Segments != 0 {
		t.Fatalf("guard retry: sync error %v, segments %d", err, draining.Metrics().V2Segments)
	}
	draining.Kill()

	if _, err := os.Lstat(guard); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("guard remains after drain: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".log" || filepath.Ext(e.Name()) == ".spare" {
			wire, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil || bytes.HasPrefix(wire, []byte("GCINLOG2")) {
				t.Fatalf("retired segment %s: v2 header or read failure, %v", e.Name(), err)
			}
		}
	}
	// An interruption after clearing the last header can leave the guard.
	if err := os.Symlink(".", guard); err != nil {
		t.Fatal(err)
	}
	checkJournalArrivals(t, openOff(), nil)
	if _, err := os.Lstat(guard); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphaned guard remains after restart: %v", err)
	}
}

func writeLegacyArrivalSegment(t *testing.T, batches [][]Entry, want [][]*points.Points) []byte {
	t.Helper()
	const seq, salt = 1, 237
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	var stream streamEncoder
	buf := segmentHeader{version: segmentV1, seq: seq, salt: salt}.append(nil)
	for i, raw := range encodeStream(&stream, seq, batches...) {
		var ages []byte
		for _, p := range want[i] {
			ages = binary.AppendVarint(ages, p.FirstArrival)
		}
		payload := appendArrivalFrame(enc.EncodeAll(raw, nil), ages)
		h := frameHeader{codec: codecStream, salt: salt, length: uint32(len(payload)), rawLength: uint32(len(raw)), points: uint32(len(batches[i])),
			crc: crc32.Checksum(payload, castagnoli), replayFrom: position{seq, segmentHeaderSize}}
		buf = append(h.append(buf), payload...)
	}
	return buf
}

func checkSegmentArrivals(t *testing.T, file io.ReaderAt, end int64, version byte, want [][]*points.Points) {
	t.Helper()
	r, err := NewSegmentReplay(file)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.seg.version != version {
		t.Fatalf("segment version %q, want %q", r.seg.version, version)
	}
	for _, frame := range want {
		got, _, _, err := r.Next(end)
		if err != nil {
			t.Fatal(err)
		}
		checkArrivalRecords(t, got, frame)
	}
	if _, _, _, err := r.Next(end); !errors.Is(err, io.EOF) {
		t.Fatalf("end of segment: %v", err)
	}
}

func checkJournalArrivals(t *testing.T, log *Log, want [][]*points.Points) {
	t.Helper()
	var got []*points.Points
	stats, err := log.Replay(func(p *points.Points) { got = append(got, p) })
	if err != nil || stats.Corrupt != 0 {
		t.Fatalf("journal replay %+v, %v", stats, err)
	}
	checkArrivalRecords(t, got, slices.Concat(want...))
}

func checkArrivalRecords(t *testing.T, got, want []*points.Points) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("replayed %d groups, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		samePoints := slices.EqualFunc(g.Data, w.Data, func(a, b points.Point) bool {
			return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
		})
		if g.Metric != w.Metric || g.FirstArrival != w.FirstArrival || !samePoints {
			t.Fatalf("group %d: replayed %+v, want %+v", i, g, w)
		}
	}
}

func TestUnsupportedSegmentVersion(t *testing.T) {
	wire := (segmentHeader{version: '3', seq: 1}).append(nil)
	if !IsSegment(bytes.NewReader(wire)) {
		t.Fatal("unknown version does not identify as an input log segment")
	}
	if reader, err := NewSegmentReplay(bytes.NewReader(wire)); !errors.Is(err, errSegmentVersion) {
		if reader != nil {
			reader.Close()
		}
		t.Fatalf("segment replay returned %v", err)
	}
	if _, err := Inspect(t.Context(), bytes.NewReader(wire), inspectionLimits(), nil); !errors.Is(err, errSegmentVersion) {
		t.Fatalf("inspection returned %v", err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "0000000000000001.log"), wire, 0600); err != nil {
		t.Fatal(err)
	}
	if log, err := Open(dir, Options{}); !errors.Is(err, errSegmentVersion) {
		if log != nil {
			log.Kill()
		}
		t.Fatalf("opening journal returned %v", err)
	}
}

// spec: Decoding 2 capture arrival offsets reuses 1 caller-provided scratch buffer.
func TestPerfArrivalFrameReusesScratch(t *testing.T) {
	scratch := make([]int64, 4)
	ages := appendArrivalFrame(nil, []byte{2, 4})
	got, err := arrivalFrame(ages, scratch)
	if err != nil || len(got) != 2 || got[0] != 1 || got[1] != 2 || &got[0] != &scratch[0] {
		t.Fatalf("arrival frame returned %v, %v", got, err)
	}
	for _, frame := range [][]byte{nil, appendArrivalFrame(nil, nil)} {
		absent, err := arrivalFrame(frame, scratch)
		if err != nil || absent != nil {
			t.Fatalf("frame without ages returned %v, %v", absent, err)
		}
	}
}

// spec: A compact input log frame with 2 unchanged arrival timestamps uses 4 bytes for its arrival column.
func TestPerfCompactArrivalColumnSize(t *testing.T) {
	first, second := NewStreamRef("first"), NewStreamRef("second")
	first.Arrival.Store(1_790_000_000_812_345_678)
	second.Arrival.Store(1_790_000_000_812_345_701)
	encoder := streamEncoder{compactArrival: true}
	frames := encodeStream(&encoder, 1,
		[]Entry{first.Entry(1, 100), second.Entry(2, 100)},
		[]Entry{first.Entry(3, 101), second.Entry(4, 101)},
	)
	if len(frames) != 2 {
		t.Fatalf("encoded %d frames, want 2", len(frames))
	}
	if got := len(appendArrivalDeltas(nil, encoder.frameAges)); got != 4 {
		t.Fatalf("arrival column with unchanged timestamps: got %d bytes, want 4", got)
	}
}
