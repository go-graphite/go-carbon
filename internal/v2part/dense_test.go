package v2part

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/partsformat"
)

func hashRow(h hash.Hash, row Row) {
	var length [4]byte
	for _, field := range [][]byte{row.Key, row.Value} {
		binary.BigEndian.PutUint32(length[:], uint32(len(field)))
		_, _ = h.Write(length[:])
		_, _ = h.Write(field)
	}
}

func denseReadModes() []ReadMode {
	modes := []ReadMode{ReadPortable, ReadAuto}
	if mmapDense {
		modes = append(modes, ReadMmap)
	}
	return modes
}

// spec: Two full 4096-slot dense archive decodes reuse 1 scratch buffer.
func TestPerfDenseDecodeScratchReuse(t *testing.T) {
	const slots = 4096
	records := make([]denseRecord, slots)
	for index := range records {
		records[index] = denseRecord{Slot: int64(index), Time: 3600 + int64(index)*60, Order: 1}
	}
	key := Key{Group: "example", VShard: 7, Part: PartID{1}, ByID: true, Local: 42, Archive: 1}
	encoded, err := partsformat.Encode(key)
	if err != nil {
		t.Fatal(err)
	}
	row := Row{Key: encoded, Value: appendDenseRun(nil, records, nil)}
	var scratch []denseRecord
	var backing *denseRecord
	for range 2 {
		visited := 0
		decode := denseVisitorWithScratch(t.Context(), func(ArchiveRow) error { visited++; return nil }, &scratch)
		if err := decode(key, row); err != nil || visited != slots || len(scratch) != slots {
			t.Fatalf("decoded %d slots in scratch of length %d: %v", visited, len(scratch), err)
		}
		if backing != nil && backing != &scratch[0] {
			t.Fatal("second decode replaced the scratch buffer")
		}
		backing = &scratch[0]
	}
}

func TestDenseGoldenExpandedDigest(t *testing.T) {
	// All four SSTs contain the same 36 invented samples and two metadata
	// envelopes. Both zstd builds and both envelope layouts must agree.
	const want = "1b5581a37b5016b4c876afd6c2ae522ef7a94e8a675e6c1fd44e3435a86fac3a"
	root := openTestRoot(t, "testdata")
	for _, stem := range []string{"dense", "dense-nocgo", "dense-header", "dense-header-nocgo"} {
		t.Run(stem, func(t *testing.T) {
			d, err := ParseDescriptor(readFixture(t, stem+"-descriptor.json"))
			if err != nil {
				t.Fatal(err)
			}
			for _, mode := range denseReadModes() {
				rows := 0
				digest := sha256.New()
				h, err := ScanDense(t.Context(), root, stem+".sst", d, mode, func(row Row) error {
					rows++
					hashRow(digest, row)
					return nil
				})
				if err != nil || h.Records != d.Coverage.Records || rows != 38 || fmt.Sprintf("%x", digest.Sum(nil)) != want {
					t.Fatalf("mode %d: %d rows, header %+v, SHA-256 %x, error %v", mode, rows, h, digest.Sum(nil), err)
				}
			}
		})
	}
}

func TestStageDenseRoundTrip(t *testing.T) {
	root := openTestRoot(t, t.TempDir())
	k := Key{Group: "example", Metric: "fixture.slots", Part: PartID{1}}
	k.VShard = partsformat.Route(k.Metric)
	d := Descriptor{
		Version: GroupFileVersion, KeyVersion: KeyVersion, Encoding: DenseEncoding,
		Scope:  Scope{Group: k.Group, VShard: k.VShard, Part: k.Part},
		Source: Provenance{Incarnation: PartID{2}, Stream: "fixture"},
	}
	values := []uint64{0, 1 << 63, 1, 0x7ff8000000000042, 0xfff8000000000017,
		math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), math.Float64bits(1.25)}
	toRow := func(k Key, v []byte) Row {
		t.Helper()
		b, err := partsformat.Encode(k)
		if err != nil {
			t.Fatal(err)
		}
		return Row{Key: b, Value: v}
	}
	var rows []Row
	for i := range maxDenseSlots + 1 {
		k.BlockStart = int64(i) * 2
		value := []byte{1, byte(i % 2)}
		value = binary.BigEndian.AppendUint64(value, uint64(3600+k.BlockStart*60))
		value = binary.BigEndian.AppendUint64(value, values[i%len(values)])
		value = binary.BigEndian.AppendUint64(value, math.MaxUint64-uint64(i))
		rows = append(rows, toRow(k, value))
	}
	k.Archive, k.BlockStart = MetadataArchive, 0
	rows = append(rows, toRow(k, []byte{0, 1, 2, 3}))
	d, err := StageDense(t.Context(), root, "dense.sst", d, rows)
	if err != nil {
		t.Fatal(err)
	}
	if d.Coverage.Records != 3 || d.Coverage.Names != 1 {
		t.Fatalf("two runs plus metadata expected, coverage %+v", d.Coverage)
	}
	for _, mode := range denseReadModes() {
		index := 0
		_, err := ScanDense(t.Context(), root, "dense.sst", d, mode, func(row Row) error {
			if index >= len(rows) || !bytes.Equal(rows[index].Key, row.Key) || !bytes.Equal(rows[index].Value, row.Value) {
				return fmt.Errorf("row %d differs", index)
			}
			index++
			return nil
		})
		if err != nil || index != len(rows) {
			t.Fatalf("mode %d: rows %d/%d: %v", mode, index, len(rows), err)
		}
	}

	stop := errors.New("stop scan")
	_, err = ScanDense(t.Context(), root, "dense.sst", d, ReadPortable, func(Row) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatalf("lost visitor error: %v", err)
	}
	if !mmapDense {
		_, err = ScanDense(t.Context(), root, "dense.sst", d, ReadMmap, func(Row) error { return nil })
		if err == nil {
			t.Fatal("mapping unexpectedly available in the portable build")
		}
	}
	d.SHA256[0] ^= 1
	_, err = ScanDense(t.Context(), root, "dense.sst", d, ReadAuto, func(Row) error {
		t.Fatal("visited a row from an unverified part")
		return nil
	})
	if !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("bad checksum: %v", err)
	}
}

func TestDenseRunBounds(t *testing.T) {
	want := []denseRecord{
		{Slot: 2, Time: 120, Bits: math.Float64bits(1.25), Order: 4, Correction: true},
		{Slot: 300, Time: 180, Bits: math.Float64bits(-8.125), Order: math.MaxUint64},
		{Slot: 303, Time: 60, Bits: math.Float64bits(2.5), Order: 1},
	}
	valid := appendDenseRun(nil, want, nil)
	got, err := decodeDenseRun(nil, 0, want[0].Slot, valid)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	for i := range valid {
		if _, err := decodeDenseRun(got, 0, want[0].Slot, valid[:i]); err == nil {
			t.Fatalf("accepted truncation at byte %d", i)
		}
	}
	for _, bad := range [][]byte{
		append(bytes.Clone(valid), 0),
		append(bytes.Clone(denseMagic), denseTagged, 0xff, 0xff, 0x7f),
		append(bytes.Clone(denseMagic), denseExtended, 0x80),
	} {
		if _, err := decodeDenseRun(got, 0, want[0].Slot, bad); err == nil {
			t.Fatalf("accepted invalid run %x", bad)
		}
	}
	if _, err := decodeDenseRun(got, 0, want[0].Slot+1, valid); err == nil {
		t.Fatal("accepted a run keyed at the wrong physical slot")
	}
}

func TestDenseStoredOrderModes(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mode   byte
		ext    byte
		orders []byte
		want   [2]uint64
	}{
		{"exact", 0, 0, []byte{7, 15}, [2]uint64{7, 8}},
		{"delta-of-delta", denseModeOrderDoD, 0, []byte{14, 8}, [2]uint64{7, 11}},
		{"linear", denseModeOrderLinear, 0, []byte{9, 4, 1, 1}, [2]uint64{9, 10}},
		{"summary", denseExtended, extOrderMaximum, []byte{11}, [2]uint64{11, 11}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := append(bytes.Clone(denseMagic), tt.mode|denseInteger)
			if tt.ext != 0 {
				b = append(b, tt.ext)
			}
			b = append(b, 2, 1, 1, 120, 0) // two slots, times 60 and 120
			b = append(b, tt.orders...)
			b = append(b, 2, 6, 3) // correction on second slot, integer values 3 and 1
			r, err := decodeDenseRun(nil, 0, 1, b)
			want := []denseRecord{
				{Slot: 1, Time: 60, Order: tt.want[0], Bits: math.Float64bits(3)},
				{Slot: 2, Time: 120, Order: tt.want[1], Bits: math.Float64bits(1), Correction: true},
			}
			if err != nil || !slices.Equal(r, want) {
				t.Fatalf("got %+v, want %+v: %v", r, want, err)
			}
		})
	}
}

func TestDenseStoredVersions(t *testing.T) {
	b := append(bytes.Clone(denseMagic), denseExtended|denseInteger, extKinds,
		3, 1, 0, 0, // three versions in one physical slot
		120, 0, 0, // timestamps 60, 120, 180
		7, 14, 3, // orders 7, 9, 10
		2, 24, 0, // correction on the materialized version, then a ghost
		6, 3, 2) // values 3, 1, 2
	r, err := decodeDenseRun(nil, 0, 1, b)
	if err != nil {
		t.Fatal(err)
	}
	want := []denseRecord{{Slot: 1, Time: 120, Order: 9, Bits: math.Float64bits(1), Correction: true, Kind: denseMat}}
	if live := liveDenseSlots(r); !slices.Equal(live, want) {
		t.Fatalf("got %+v, want %+v", live, want)
	}
}

func TestDenseReplayMarker(t *testing.T) {
	rows := []denseRecord{
		{Slot: 11, Time: 120, Order: 4, Replayed: true, Correction: true, Bits: 0x7ff8000000000042},
		{Slot: 12, Time: 180, Order: 5, Bits: 1 << 63},
		{Slot: 13, Time: 240, Order: 6, Replayed: true},
	}
	wire := appendDenseRun(nil, rows, nil)
	got, err := decodeDenseRun(nil, 0, rows[0].Slot, wire)
	if err != nil || !slices.Equal(got, rows) {
		t.Fatalf("dense replay rows = %+v, %v", got, err)
	}
	const positions = 3
	// Aligned timestamps, three single-byte slots and orders, one
	// correction byte. The replay bitmap is the next byte.
	flag := 6 + 1 + positions + 2 + positions + 1
	for _, mutation := range []byte{0, 0xff} {
		corrupt := bytes.Clone(wire)
		corrupt[flag] = mutation
		if _, err := decodeDenseRun(nil, 0, rows[0].Slot, corrupt); err == nil {
			t.Fatalf("accepted noncanonical replay bitmap %#x", mutation)
		}
	}
}
