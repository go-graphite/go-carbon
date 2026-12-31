package v2core

import (
	"encoding/binary"
	"testing"
)

// TestL0WireIDCompact: the L0 wire form round-trips NumericIDs and packed
// IDs at every field edge, takes 5 uvarint bytes for a packed ID in the
// first 8 groups with up to 2^15 names per vshard (the packed ID takes 8),
// and l0ID refuses values l0WireID never writes.
func TestL0WireIDCompact(t *testing.T) {
	ids := []uint64{1, 2, 1 << 31, 1<<62 + 5}
	for _, g := range []uint16{0, 1, 7, 8, maxPackedGroups - 1} {
		for _, v := range []uint16{0, 1, 4095} {
			for _, d := range []uint32{0, 1, 255, 1<<15 - 1, 1 << 31, 1<<32 - 1} {
				ids = append(ids, PackID(g, v, d))
			}
		}
	}
	for _, id := range ids {
		got, ok := l0ID(l0WireID(id))
		if !ok || got != id {
			t.Fatalf("%#x -> wire %#x -> %#x ok=%v", id, l0WireID(id), got, ok)
		}
	}
	var buf [binary.MaxVarintLen64]byte
	for _, g := range []uint16{1, 7} {
		if n := binary.PutUvarint(buf[:], l0WireID(PackID(g, 4095, 1<<15-1))); n != 5 {
			t.Fatalf("group %d: packed ID takes %d wire bytes, want 5", g, n)
		}
	}
	for _, w := range []uint64{1 << 49, 1<<13 | 1<<61 | 1} {
		if _, ok := l0ID(w | 1); ok {
			t.Fatalf("wire %#x accepted", w|1)
		}
	}
}

// TestL0DeltaBits checks both the implicit row and the full body in a
// single stream. Deltas may wrap at the integer boundaries, point times
// and clocks may regress, and float payloads are uninterpreted bits.
func TestL0DeltaBits(t *testing.T) {
	id := PackID(13, 4095, 1<<32-1)
	plain := func(order uint64, clock, time int64, bits uint64) Batch {
		return Batch{ID: id, Order: order, Clock: clock, Points: []Row{{ID: id, Time: time, Bits: bits, Seq: order}}}
	}
	apps := []Batch{
		plain(1<<64-2, 1<<63-1, -1<<63, 0x7ff8000000000042),
		plain(1<<64-1, -1<<63, 1<<63-1, 0x8000000000000000),
		{ID: id, Order: 0, Clock: -10, Policy: []byte("policy"), Points: []Row{{ID: id - 3, Time: -100, Bits: 0x7ff0000000000000, Seq: 9}}},
		plain(0, -10, 1<<63-1, 0xfff0000000000000),
		plain(31, -10, 1<<63-2, 0),
		plain(63, -11, 1<<63-2, 1),
		plain(10, -11, 0, 0x7ff0000000000001),
	}
	image := encodeL0(nil, PendingBatches(apps))
	got, err := decodeL0(image)
	if err != nil || len(got) != len(apps) {
		t.Fatalf("decode: got %d apps, want %d, err=%v", len(got), len(apps), err)
	}
	for i := range apps {
		if !samePendingApp(&got[i], &apps[i]) {
			t.Fatalf("app %d: got %+v, want %+v", i, got[i], apps[i])
		}
	}
}
