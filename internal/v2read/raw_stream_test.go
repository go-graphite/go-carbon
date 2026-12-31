package v2read

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestRawArchiveStreamWrapped(t *testing.T) {
	const width = v2core.RawArchiveStreamMinSlots
	const points = 4 * width
	const first, last = points - width, width
	const payloadNaN = 0x7ff8000000000042
	const negZero = 1 << 63
	for _, variant := range []string{"unique", "overlap", "cached low interval"} {
		t.Run(variant, func(t *testing.T) {
			policy := v2core.RollupPolicy{Name: "raw.metric", Group: "test", Config: sealrollup.Config{
				Method: sealrollup.Sum, XFilesFactor: 1,
				Archives: []sealrollup.Archive{{Step: 1, Count: points}, {Step: 2, Count: points}},
			}}
			db, err := pebble.Open(t.TempDir(), &pebble.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			row := func(slot, stamp int64, order, bits uint64) sealrollup.Record {
				return sealrollup.Record{Delta: sealrollup.Delta{Slot: slot, Order: order, Sample: Sample{Time: stamp, Bits: bits}}}
			}
			tail := []sealrollup.Record{
				row(3, points+3, 7, negZero),
				row(points-2, points-2, 8, math.Float64bits(7)),
			}
			head := []sealrollup.Record{
				row(0, points, 3, payloadNaN),
				row(1, 2*points+1, 4, math.Float64bits(30)),
				row(2, points+2, 2, math.Float64bits(42)),
			}
			if variant == "overlap" {
				// The incoming run shadows the other run's slot zero with a
				// newer epoch and replaces an equal-time point by order.
				// Both overlaps are in the low range, after the high range wrote.
				tail = append([]sealrollup.Record{row(0, 2*points, 6, math.Float64bits(9))}, tail...)
				head = append(head, row(3, points+3, 3, math.Float64bits(11)))
			}
			head = append(head, row(points-1, points-1, 3, math.Float64bits(5)))
			putRawStreamPart(t, db, policy, 1, 4, 0, head)
			putRawStreamPart(t, db, policy, 2, 5, 0, nil)
			putRawStreamPart(t, db, policy, 3, 9, 2, tail)

			pin := db.NewSnapshot()
			defer pin.Close()
			newView := func() *v2core.RollupSnapshot {
				t.Helper()
				view, err := v2core.NewRollupSnapshot(t.Context(), pin, nil, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				return view
			}
			name := string(policy.Name)
			view := newView()
			touched := map[int64]bool{}
			array := func(Sample) error { t.Fatal("first-use range retained an array"); return nil }
			write := func(slot, _ int64, _ uint64) bool {
				unique := !touched[slot]
				touched[slot] = true
				return unique
			}
			err = view.ScanRawArchiveRender(t.Context(), name, first, last, true, array, write)
			if variant == "overlap" {
				if !errors.Is(err, v2core.ErrRawArchiveReplay) {
					t.Fatalf("overlapping runs returned %v", err)
				}
			} else {
				if err != nil || len(touched) != 5 || touched[2] {
					t.Fatalf("streamed slots %v, error %v", touched, err)
				}
				for range 2 {
					var used []int64
					err := view.ScanRawArchiveRender(t.Context(), name, first, last, true, func(p Sample) error {
						used = append(used, p.Time)
						return nil
					}, func(int64, int64, uint64) bool {
						t.Fatal("repeated range bypassed the full-array path")
						return false
					})
					if !slices.Equal(used, []int64{points - 2, points - 1, points, 2*points + 1, points + 3}) || err != nil {
						t.Fatalf("retained samples %v, error %v", used, err)
					}
				}
			}

			view = newView()
			if variant == "cached low interval" {
				err = view.ScanArchiveSamples(t.Context(), name, 0, 0, last, func(Sample) error { return nil })
				if err != nil {
					t.Fatal(err)
				}
			}
			source := &sealedSource{metric: &metricState{sealed: view, name: name, policy: policy, meta: v2core.RollupMetadata{ID: 7}}}
			s, workspace, err := render(t.Context(), testMetric([]Archive{{1, points}, {2, points}}), source, first-1, points+last-1, points+last-1, 2*width*32)
			if workspace != nil {
				defer releaseRenderWorkspace(workspace)
			}
			if err != nil || s == nil {
				t.Fatalf("render: %v", err)
			}
			wantTouched := []uint32{width - 2, width - 1, width, width + 1, width + 3}
			gotTouched := slices.Clone(workspace.touched)
			slices.Sort(gotTouched)
			if !slices.Equal(gotTouched, wantTouched) {
				t.Fatalf("touched slots = %v, want %v", gotTouched, wantTouched)
			}
			wantZero := uint64(payloadNaN)
			if variant == "overlap" {
				wantZero = math.Float64bits(math.NaN())
			}
			if !s.Occupied[width-2] || !s.Occupied[width-1] ||
				!s.Occupied[width] || math.Float64bits(s.Values[width]) != wantZero ||
				!s.Occupied[width+1] || !math.IsNaN(s.Values[width+1]) ||
				s.Occupied[width+2] || !math.IsNaN(s.Values[width+2]) ||
				!s.Occupied[width+3] || math.Float64bits(s.Values[width+3]) != negZero {
				t.Fatalf("wrapped values = %v, occupied = %v", s.Values[width:width+4], s.Occupied[width:width+4])
			}
			bucket, ok := sealrollup.AggregateWindow(policy.Config, 1, points-2, []Sample{
				{Time: points - 2, Bits: math.Float64bits(s.Values[width-2])},
				{Time: points - 1, Bits: math.Float64bits(s.Values[width-1])},
			})
			if !ok || math.Float64frombits(bucket.Bits) != 12 {
				t.Fatalf("bucket across parts = %+v, present %t, want 12", bucket, ok)
			}
		})
	}
}

func TestRawArchiveStreamRowGroups(t *testing.T) {
	const groupRows = 64
	const rowsPerRun = 2*groupRows + 1
	const points = v2core.RawArchiveStreamMinSlots
	const frontier = 256
	const cut = groupRows + 11
	policy := v2core.RollupPolicy{Name: "raw.groups", Group: "test", Config: sealrollup.Config{
		Method:   sealrollup.Last,
		Archives: []sealrollup.Archive{{Step: 1, Count: points}},
	}}
	for _, tt := range []struct {
		name        string
		cancelAfter int
		reset       uint64
		badFrontier bool
		wantWrites  int
		wantError   string
	}{
		{name: "cross two boundaries", wantWrites: rowsPerRun},
		{name: "cancel inside group", cancelAfter: 5, wantWrites: groupRows, wantError: context.Canceled.Error()},
		{name: "cancel in final group", cancelAfter: rowsPerRun, wantWrites: rowsPerRun, wantError: context.Canceled.Error()},
		{name: "reset cuts group", reset: cut, wantWrites: rowsPerRun - cut},
		{name: "frontier cuts group", badFrontier: true, wantWrites: cut, wantError: "invalid rollup slot/frontier"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rows := make([]sealrollup.Record, rowsPerRun)
			for i := range rows {
				slot := int64(i + 1)
				rows[i] = sealrollup.Record{Delta: sealrollup.Delta{
					Slot: slot, Order: uint64(slot), Sample: Sample{Time: slot, Bits: uint64(slot)},
				}}
			}
			if tt.badFrontier {
				rows[cut].Order = frontier + 1
			}
			db, err := pebble.Open(t.TempDir(), &pebble.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			putRawStreamPart(t, db, policy, 1, frontier, tt.reset, rows)
			pin := db.NewSnapshot()
			defer pin.Close()
			view, err := v2core.NewRollupSnapshot(t.Context(), pin, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			writes := 0
			err = view.ScanRawArchiveRender(ctx, string(policy.Name), 0, points, false, func(Sample) error {
				t.Fatal("first-use range retained an array")
				return nil
			}, func(slot, stamp int64, bits uint64) bool {
				writes++
				wantSlot := int64(tt.reset) + int64(writes)
				if slot != wantSlot || stamp != wantSlot || bits != uint64(wantSlot) {
					t.Fatalf("write %d got (%d, %d, %#x), want slot, stamp and bits %d", writes, slot, stamp, bits, wantSlot)
				}
				if writes == tt.cancelAfter {
					cancel()
				}
				return true
			})
			if tt.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || err.Error() != tt.wantError {
				t.Fatalf("scan error = %v, want %q", err, tt.wantError)
			}
			if writes != tt.wantWrites {
				t.Fatalf("got %d writes, want %d", writes, tt.wantWrites)
			}
		})
	}
}

func putRawStreamPart(t *testing.T, db *pebble.DB, policy v2core.RollupPolicy, part byte, frontier, reset uint64, rows []sealrollup.Record) {
	t.Helper()
	definition, err := v2core.EncodeRollupPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := sealrollup.PolicyDigest(policy.Config)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(v2core.RollupMetadata{Version: 2, ID: 7, Policy: definition, ResetOrder: reset,
		Frontier: sealrollup.Frontier{Order: frontier, Policy: digest}})
	if err != nil {
		t.Fatal(err)
	}
	put := func(archive uint32, slot int64, value []byte) {
		t.Helper()
		key, err := v2part.Encode(v2part.Key{Group: policy.Group, VShard: v2part.Route(policy.Name), Metric: policy.Name,
			Part: v2part.PartID{part}, Archive: archive, BlockStart: slot})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Set(key, value, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	put(v2part.MetadataArchive, 0, meta)
	if len(rows) != 0 {
		value, err := v2part.EncodeSlots(rows)
		if err != nil {
			t.Fatal(err)
		}
		put(0, rows[0].Slot, value)
	}
}
