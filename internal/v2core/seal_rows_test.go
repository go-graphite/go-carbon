package v2core

import (
	"cmp"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

// TestSealKeysMatchBatches reads every application of frozen pending views
// as the seal planner does (sealKeys order, sealBatches) and requires
// exactly the decoded applications, stably sorted by ID. The views mix
// escapes (wide IDs, with and without, and wide times), multi-point packets,
// explicit Seq, clock changes, packet splits and cold segments between rows.
func TestSealKeysMatchBatches(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		s := newPendingRowsScript(seed, seed == 1)
		for _, narrow := range []bool{false, true} {
			var head pendingHead
			for pi, packet := range s.packets {
				if narrow {
					packet = slices.DeleteFunc(slices.Clone(packet), func(b coreBatch) bool { return b.ID > sealKeyPosMask })
				}
				if pi%5 == 3 {
					packet = slices.Clone(packet)
					for i := range packet {
						packet[i].Registered, packet[i].Policy = nil, []byte("cold")
					}
				}
				head.add(packet, s.find)
			}
			view := head.view(s.find)
			want := slices.Clone(view.Batches())
			slices.SortStableFunc(want, func(a, b coreBatch) int { return cmp.Compare(a.ID, b.ID) })
			keys, spare, maxID, wide, points := view.sealKeys(nil, nil)
			if wide == narrow || len(keys) != len(want) {
				t.Fatalf("seed %d narrow %v: wide %v, %d keys for %d applications", seed, narrow, wide, len(keys), len(want))
			}
			batches := make([]sealrollup.Batch, len(keys))
			view.sealBatches(keys, spare, make([]sealrollup.Sample, points), batches)
			total, top := 0, uint64(0)
			for i, k := range keys {
				pos := int(uint32(k))
				id := view.idAt(pos)
				a, w := &batches[i], &want[i]
				if id != w.ID || a.Order != w.Order || a.Now != w.Clock || len(a.Points) != len(w.Points) || (view.sealCold(pos) != nil) != (w.Policy != nil) || (!wide && k>>32 != w.ID) {
					t.Fatalf("seed %d narrow %v: application %d is id %d order %d clock %d points %d, want %d %d %d %d", seed, narrow, i, id, a.Order, a.Now, len(a.Points), w.ID, w.Order, w.Clock, len(w.Points))
				}
				got := a.Points
				for j, p := range w.Points {
					if want := (sealrollup.Sample{Time: p.Time, Bits: p.Bits, Sequence: p.Seq}); got[j] != want {
						t.Fatalf("seed %d narrow %v: application %d sample %d is %+v, want %+v", seed, narrow, i, j, got[j], want)
					}
				}
				total, top = total+len(w.Points), max(top, w.ID)
			}
			if points != total || maxID != top {
				t.Fatalf("seed %d narrow %v: %d points max ID %d, want %d and %d", seed, narrow, points, maxID, total, top)
			}
		}
	}
}

func TestSealBatchesSuffixKeepsApplicationOrder(t *testing.T) {
	var pending pendingRows
	pending.append([]coreBatch{{ID: 8, Order: 1, Clock: 10, Points: []row{
		{ID: 8, Time: 7, Seq: 1},
		{ID: 8, Time: 8, Seq: 1},
	}}})
	pending.append([]coreBatch{
		{ID: 9, Order: 2, Clock: 20, Points: []row{{ID: 9, Time: 17, Bits: 1, Seq: 11}, {ID: 9, Time: 18, Bits: 2, Seq: 12}}},
		{ID: 3, Order: 3, Clock: 20, Points: []row{{ID: 3, Time: 18, Bits: 3, Seq: 3}}},
		{ID: 9, Order: 4, Clock: 20, Points: []row{{ID: 9, Time: 18, Bits: 4, Seq: 4}}},
	})
	var head pendingHead
	head.addRows(&pending)
	view := head.rawView(nil).Suffix(2) // packet offsets still refer to the untrimmed rows
	keys, spare, _, _, points := view.sealKeys(nil, nil)
	got := make([]sealrollup.Batch, len(keys))
	view.sealBatches(keys, spare, make([]sealrollup.Sample, points), got)

	want := []sealrollup.Batch{
		{Order: 3, Now: 20, Points: []sealrollup.Sample{{Time: 18, Bits: 3, Sequence: 3}}},
		{Order: 2, Now: 20, Points: []sealrollup.Sample{{Time: 17, Bits: 1, Sequence: 11}, {Time: 18, Bits: 2, Sequence: 12}}},
		{Order: 4, Now: 20, Points: []sealrollup.Sample{{Time: 18, Bits: 4, Sequence: 4}}},
	}
	if len(got) != len(want) {
		t.Fatalf("decoded %d applications, want %d", len(got), len(want))
	}
	for i, b := range got {
		w := want[i]
		if b.Order != w.Order || b.Now != w.Now || !slices.Equal(b.Points, w.Points) || cap(b.Points) != len(b.Points) {
			t.Fatalf("application %d = %+v, want %+v with a bounded point slice", i, b, w)
		}
	}
}
