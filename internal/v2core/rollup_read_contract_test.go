package v2core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestArchiveSampleScanContracts(t *testing.T) {
	record := func(slot int64, order uint64) sealrollup.Record {
		return sealrollup.Record{Delta: sealrollup.Delta{
			Slot: slot, Order: order, Sample: sealrollup.Sample{Time: slot, Bits: order},
		}, Correction: order%2 != 0}
	}
	for _, tc := range []struct {
		name       string
		rows       []sealrollup.Record
		ordinal    uint32
		history    bool
		resetOrder uint64
		summary    bool
		sourceMax  uint64
		cancel     bool
		versions   bool
		wantErr    string
		wantOrders []uint64
	}{
		{name: "slot", rows: []sealrollup.Record{record(1, 6), record(100, 7)},
			wantErr: "invalid rollup slot/frontier", wantOrders: []uint64{6}},
		{name: "frontier", rows: []sealrollup.Record{record(1, 11)}, wantErr: "invalid rollup slot/frontier"},
		{name: "ordinal", rows: []sealrollup.Record{record(1, 7)}, ordinal: 1, wantErr: "unexpected rollup ordinal"},
		{name: "summary under history", rows: []sealrollup.Record{record(1, 7)}, summary: true, history: true,
			wantErr: "order summary under history policy or legacy reset"},
		{name: "summary under legacy reset", rows: []sealrollup.Record{record(1, 7)}, summary: true, resetOrder: 1,
			wantErr: "order summary under history policy or legacy reset"},
		{name: "summary beyond source", rows: []sealrollup.Record{record(1, 9)}, summary: true, sourceMax: 8,
			wantErr: "order summary outside source frontier"},
		{name: "cancel between rows", rows: []sealrollup.Record{record(1, 6), record(2, 7)}, cancel: true,
			wantErr: context.Canceled.Error(), wantOrders: []uint64{6}},
		{name: "all versions", rows: []sealrollup.Record{record(1, 6), record(1, 7)}, versions: true, wantOrders: []uint64{6, 7}},
		{name: "slot winner", rows: []sealrollup.Record{record(1, 6), record(1, 7), record(2, 8)}, wantOrders: []uint64{7, 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := sealrollup.Config{Method: sealrollup.Last, Archives: []sealrollup.Archive{{Step: 1, Count: 100}}}
			if tc.history {
				config.Archives = append(config.Archives, sealrollup.Archive{Step: 10, Count: 100})
			}
			policy := RollupPolicy{Name: "scan.metric", Group: "test", Config: config}
			encoded, err := EncodeRollupPolicy(policy)
			if err != nil {
				t.Fatal(err)
			}
			digest, err := sealrollup.PolicyDigest(config)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := json.Marshal(RollupMetadata{Version: 2, ID: 1, Policy: encoded,
				ResetOrder: tc.resetOrder,
				Frontier:   sealrollup.Frontier{Order: 10, Policy: digest}})
			if err != nil {
				t.Fatal(err)
			}
			db, err := pebble.Open(t.TempDir(), &pebble.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			part := v2part.Key{Group: policy.Group, VShard: v2part.Route(policy.Name), Metric: policy.Name, Part: v2part.PartID{1}}
			put := func(archive uint32, slot int64, ordinal uint32, value []byte) {
				key := part
				key.Archive, key.BlockStart, key.Ordinal = archive, slot, ordinal
				k, err := v2part.Encode(key)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.Set(k, value, pebble.NoSync); err != nil {
					t.Fatal(err)
				}
			}
			put(v2part.MetadataArchive, 0, 0, metadata)
			value, err := v2part.EncodeSlots(tc.rows)
			if err != nil {
				t.Fatal(err)
			}
			if tc.summary {
				// For one row, an order summary encodes the same single order.
				// Set the extended-header and maximum-order bits.
				header := append([]byte(nil), value[:5]...)
				header[4] |= 1 << 3
				value = append(append(header, 1<<1), value[5:]...)
				if !v2part.HasOrderSummary(value) {
					t.Fatal("fixture is missing its order summary")
				}
			}
			put(0, tc.rows[0].Slot, tc.ordinal, value)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			snapshot := db.NewSnapshot()
			defer snapshot.Close()
			view, err := NewRollupSnapshot(ctx, snapshot, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			name := string(policy.Name)
			m := view.metrics[name]
			if m == nil {
				t.Fatal("fixture did not publish its metric")
			}
			parts := view.metricParts(name, m)
			if tc.sourceMax != 0 {
				// The bytes are in the snapshot. Supply just the source
				// assertion that an imported part would provide.
				parts[0].part.imported = &partImport{Descriptor: v2part.Descriptor{
					Source: v2part.Provenance{MinOrder: 1, MaxOrder: tc.sourceMax},
				}}
			}
			checkError := func(err error) {
				t.Helper()
				if tc.wantErr == "" {
					if err != nil {
						t.Fatal(err)
					}
				} else if err == nil || err.Error() != tc.wantErr {
					t.Fatalf("scan error = %v, want %q", err, tc.wantErr)
				}
			}
			var visited []sealrollup.Record
			err = view.eachPartRecord(ctx, name, m, parts, 0, 0, 100, tc.versions, nil,
				func(r sealrollup.Record, _ partOrigin) error {
					visited = append(visited, r)
					if tc.cancel {
						cancel()
					}
					return nil
				})
			checkError(err)
			if tc.cancel && !errors.Is(err, context.Canceled) {
				t.Fatalf("scan error = %v, want context.Canceled", err)
			}
			var orders []uint64
			for _, r := range visited {
				orders = append(orders, r.Order)
			}
			if !slices.Equal(orders, tc.wantOrders) {
				t.Fatalf("visited orders %v, want %v", orders, tc.wantOrders)
			}
			// A cold sample scan resolves all parts before publishing any winner.
			// Corrupt input therefore produces the original error with zero visits.
			if tc.versions {
				return
			}
			if tc.cancel {
				err = view.ScanArchiveSamples(ctx, name, 0, 0, 100, func(p sealrollup.Sample) error {
					t.Fatalf("canceled cold scan visited %+v", p)
					return nil
				})
				checkError(err)
				return
			}
			var want []sealrollup.Sample
			if tc.wantErr == "" {
				for _, r := range visited {
					want = append(want, sealrollup.Sample{Time: r.Sample.Time, Bits: r.Sample.Bits, Sequence: r.Order})
				}
			}
			var got []sealrollup.Sample
			collect := func(p sealrollup.Sample) error {
				got = append(got, p)
				return nil
			}
			checkError(view.ScanArchiveSamples(ctx, name, 0, 0, 100, collect))
			if !slices.Equal(got, want) {
				t.Fatalf("first samples %+v, want %+v", got, want)
			}
			if tc.wantErr != "" {
				return
			}
			view.snapshot = nil // only the populated cache can serve subsequent scans
			got = nil
			checkError(view.ScanArchiveSamples(ctx, name, 0, 0, 100, collect))
			if !slices.Equal(got, want) {
				t.Fatalf("warm samples %+v, want %+v", got, want)
			}
			got = nil
			checkError(view.ScanArchiveSamples(ctx, name, 0, 1, 2, collect))
			if !slices.Equal(got, want[:1]) {
				t.Fatalf("covered samples %+v, want %+v", got, want[:1])
			}
			stop := errors.New("stop visiting")
			visits := 0
			err = view.ScanArchiveSamples(ctx, name, 0, 0, 100, func(sealrollup.Sample) error {
				visits++
				cancel()
				return stop
			})
			if !errors.Is(err, stop) || visits != 1 {
				t.Fatalf("warm visitor saw %d samples and returned %v, want one visit and %v", visits, err, stop)
			}
			got = nil
			err = view.ScanArchiveSamples(ctx, name, 0, 0, 100, collect)
			if !errors.Is(err, context.Canceled) || err.Error() != context.Canceled.Error() || !slices.Equal(got, want) {
				t.Fatalf("canceled warm scan = %+v, %v, want %+v, %v", got, err, want, context.Canceled)
			}
		})
	}
}
