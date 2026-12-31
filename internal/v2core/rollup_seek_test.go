package v2core

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestArchiveSeekBounds(t *testing.T) {
	// Equal-length names on the same virtual shard, in encoded key order.
	const previous, name, empty, reset = "seek.metric.01269", "seek.metric.01312", "seek.metric.03414", "seek.metric.04080"
	config := sealrollup.Config{Method: sealrollup.Last, Archives: []sealrollup.Archive{{Step: 1, Count: 8}}}
	digest, err := sealrollup.PolicyDigest(config)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	put := func(key v2part.Key, value []byte) {
		t.Helper()
		encoded, err := v2part.Encode(key)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Set(encoded, value, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	zero := sealrollup.Sample{Time: 120, Bits: 1 << 63, Sequence: 4}
	one := sealrollup.Sample{Time: 121, Bits: 0x7ff8000000000042, Sequence: 6}
	high := sealrollup.Sample{Time: 119, Bits: 7, Sequence: 3}
	for i, fixture := range []struct {
		name       v2part.ID
		resetOrder uint64
		samples    []sealrollup.Sample
	}{
		{name: previous, samples: []sealrollup.Sample{{Time: 120, Bits: 99, Sequence: 1}}},
		{name: name, samples: []sealrollup.Sample{zero, one, high}},
		{name: empty},
		{name: reset, resetOrder: 5, samples: []sealrollup.Sample{zero, one}},
	} {
		policy, err := EncodeRollupPolicy(RollupPolicy{Name: fixture.name, Group: "test", Config: config})
		if err != nil {
			t.Fatal(err)
		}
		key := v2part.Key{Group: "test", VShard: v2part.Route(name), Part: v2part.PartID{1}, Metric: fixture.name}
		meta, err := json.Marshal(RollupMetadata{Version: 2, ID: uint64(i + 1), Policy: policy,
			ResetOrder: fixture.resetOrder, Frontier: sealrollup.Frontier{Order: 10, Policy: digest}})
		if err != nil {
			t.Fatal(err)
		}
		key.Archive = v2part.MetadataArchive
		put(key, meta)
		if len(fixture.samples) == 0 {
			continue
		}
		var rows []sealrollup.Record
		for _, sample := range fixture.samples {
			rows = append(rows, sealrollup.Record{Delta: sealrollup.Delta{
				Slot: sample.Time % 8, Order: sample.Sequence, Sample: sample,
			}})
		}
		run, err := v2part.EncodeSlots(rows)
		if err != nil {
			t.Fatal(err)
		}
		key.Archive, key.BlockStart = 0, rows[0].Slot
		put(key, run)
	}
	snapshot := db.NewSnapshot()
	defer snapshot.Close()
	view, err := NewRollupSnapshot(t.Context(), snapshot, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	view.cache.limit = 0

	for _, tc := range []struct {
		label, name string
		first, last int64
		wrapped     bool
		want        []sealrollup.Sample
	}{
		{label: "slot zero with preceding name", name: name, last: 2, want: []sealrollup.Sample{zero, one}},
		{label: "slot one inside run", name: name, first: 1, last: 2, want: []sealrollup.Sample{one}},
		{label: "wrapped archive", name: name, first: 7, last: 2, wrapped: true, want: []sealrollup.Sample{high, zero, one}},
		{label: "no runs", name: empty, last: 2},
		{label: "reset name", name: reset, last: 2, want: []sealrollup.Sample{one}},
	} {
		t.Run(tc.label, func(t *testing.T) {
			var got []sealrollup.Sample
			visit := func(sample sealrollup.Sample) error {
				got = append(got, sample)
				return nil
			}
			var err error
			if tc.wrapped {
				err = view.ScanWrappedRawArchiveSamples(t.Context(), tc.name, tc.first, tc.last, visit)
			} else {
				err = view.ScanArchiveSamples(t.Context(), tc.name, 0, tc.first, tc.last, visit)
			}
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("scan = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}
