package v2core

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestArchiveMissMergesPartsAndCachedWinners(t *testing.T) {
	ctx := t.Context()
	config := sealrollup.Config{Method: sealrollup.Last, Archives: []sealrollup.Archive{{Step: 1, Count: 100}}}
	policy := RollupPolicy{Name: "merge.metric", Group: "test", Config: config}
	name := string(policy.Name)
	encoded, err := EncodeRollupPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := sealrollup.PolicyDigest(config)
	if err != nil {
		t.Fatal(err)
	}
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	putPart := func(id byte, rows ...sealrollup.Record) {
		t.Helper()
		key := v2part.Key{Group: policy.Group, VShard: v2part.Route(policy.Name), Metric: policy.Name, Part: v2part.PartID{id}}
		put := func(archive uint32, slot int64, value []byte) {
			t.Helper()
			key.Archive, key.BlockStart = archive, slot
			k, err := v2part.Encode(key)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Set(k, value, pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		meta := RollupMetadata{Version: 1, ID: 1, Policy: encoded,
			Frontier: sealrollup.Frontier{Order: uint64(20 + id), Policy: digest}}
		value, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		put(v2part.MetadataArchive, 0, value)
		value, err = v2part.EncodeSlots(rows)
		if err != nil {
			t.Fatal(err)
		}
		put(0, rows[0].Slot, value)
	}
	row := func(slot int64, order uint64) sealrollup.Record {
		return sealrollup.Record{Delta: sealrollup.Delta{
			Slot: slot, Order: order, Sample: sealrollup.Sample{Time: 100 + slot, Bits: order},
		}}
	}
	open := func(prior *RollupSnapshot) *RollupSnapshot {
		t.Helper()
		snapshot := db.NewSnapshot()
		t.Cleanup(func() {
			if err := snapshot.Close(); err != nil {
				t.Error(err)
			}
		})
		view, err := NewRollupSnapshot(ctx, snapshot, prior, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	scan := func(view *RollupSnapshot) ([]sealrollup.Record, error) {
		var got []sealrollup.Record
		err := view.scanArchiveParts(ctx, name, 0, 0, 100, func(r sealrollup.Record, _ partOrigin) error {
			got = append(got, r)
			return nil
		})
		return got, err
	}
	check := func(view *RollupSnapshot, want []sealrollup.Record) {
		t.Helper()
		got, err := scan(view)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("scan = %+v, %v; want %+v", got, err, want)
		}
	}

	tied := row(50, 11)
	newer := row(40, 12)
	same := tied
	same.Correction = true
	putPart(1, row(40, 7), tied, row(60, 10))
	prior := open(nil)
	check(prior, []sealrollup.Record{row(40, 7), tied, row(60, 10)})

	putPart(2, row(10, 8), row(40, 9), newer, same)
	putPart(3, row(20, 13), row(70, 14))
	want := []sealrollup.Record{row(10, 8), row(20, 13), newer, tied, row(60, 10), row(70, 14)}
	cold, extended := open(nil), open(prior)
	if extended.cache != prior.cache || extended.cache.count != 1 {
		t.Fatal("extended snapshot should have one cached run")
	}
	check(cold, want)
	check(extended, want)
	check(extended, want) // Complete cache hit retains the same winner and flags.

	var all []uint64
	m := extended.metrics[name]
	err = extended.eachPartRecord(ctx, name, m, extended.metricParts(name, m), 0, 0, 100, true, nil,
		func(r sealrollup.Record, _ partOrigin) error {
			if r.Slot == 40 {
				all = append(all, r.Order)
			}
			return nil
		})
	if err != nil || !slices.Equal(all, []uint64{7, 9, 12}) {
		t.Fatalf("all versions = %v, %v", all, err)
	}

	conflict := tied
	conflict.Sample.Bits++
	putPart(4, row(30, 15), conflict)
	for _, view := range []*RollupSnapshot{open(nil), open(extended)} {
		count := view.cache.count
		got, err := scan(view)
		if err == nil || err.Error() != "conflicting rollup replacement order" || len(got) != 0 || view.cache.count != count {
			t.Fatalf("conflicting scan = %+v, %v; cache count %d (was %d)", got, err, view.cache.count, count)
		}
	}
}

func TestArchiveRunMergeStable(t *testing.T) {
	for _, slots := range [][][]int64{
		{{4, 6}, {0, 1, 2}},
		{{4, 5, 6}, {0, 1}},
		{{0, 2, 4}, {1, 2}},
		{{0, 2}, {1, 2, 4}, {0, 2, 3}, {1, 2}, {0, 6}},
	} {
		var rows []slotCandidate
		var ends []int
		for i, run := range slots {
			for j, slot := range run {
				flags := uint32(slot)
				if i%2 == 0 {
					flags |= slotCorrection
				}
				rows = append(rows, slotCandidate{order: uint64(j + 1), slotFlags: flags, source: i})
			}
			ends = append(ends, len(rows))
		}
		want := slices.Clone(rows)
		slices.SortStableFunc(want, func(a, b slotCandidate) int { return cmp.Compare(a.slot(), b.slot()) })
		mergeArchiveRuns(rows, ends, nil)
		if !slices.Equal(rows, want) {
			t.Fatalf("merge %v = %+v; want %+v", slots, rows, want)
		}
	}
}

func TestArchiveSampleScanContracts(t *testing.T) {
	record := func(slot int64, order uint64) sealrollup.Record {
		return sealrollup.Record{Delta: sealrollup.Delta{
			Slot: slot, Order: order, Sample: sealrollup.Sample{Time: 100 + slot, Bits: order},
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
		first      int64
		last       int64
		reserved   int
		wantErr    string
		wantOrders []uint64
	}{
		{name: "slot", rows: []sealrollup.Record{record(1, 6), record(100, 7)},
			wantErr: "invalid rollup slot/frontier", wantOrders: []uint64{6}},
		{name: "frontier", rows: []sealrollup.Record{record(1, 11)}, wantErr: "invalid rollup slot/frontier"},
		{name: "frontier after visible row", rows: []sealrollup.Record{record(1, 7), record(2, 11)},
			first: 1, last: 2, wantErr: "invalid rollup slot/frontier", wantOrders: []uint64{7}},
		{name: "filtered span in reused scratch", rows: []sealrollup.Record{
			record(0, 10), record(1, 7), record(2, 5), record(3, 9), record(8, 10),
		}, first: 1, last: 8, resetOrder: 5, reserved: 4, wantOrders: []uint64{7, 9}},
		{name: "full reservation with rejected tail", rows: []sealrollup.Record{
			record(1, 6), record(2, 7), record(3, 8), record(4, 9),
		}, last: 4, reserved: 4, wantOrders: []uint64{6, 7, 8}},
		{name: "one visible row", rows: []sealrollup.Record{record(1, 7)}, reserved: 1, wantOrders: []uint64{7}},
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
			first, last := tc.first, tc.last
			if last == 0 {
				last = 100
			}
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
			err = view.eachPartRecord(ctx, name, m, parts, 0, first, last, tc.versions, nil,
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
			if tc.reserved != 0 {
				stale := slotCandidate{bits: 42, order: 43, source: 0, time: 44, slotFlags: 45}
				storage := slices.Repeat([]slotCandidate{stale}, tc.reserved+1)
				older := archiveSource{sequence: 99}
				candidates := archiveCandidates{rows: storage[:1], sources: []archiveSource{older}}
				checkError(view.eachPartRecordRuns(ctx, name, m, parts, 0, first, last, false, nil, nil, nil, &candidates, nil, nil))
				if len(candidates.rows) != 1+len(visited) {
					t.Fatalf("published %d new candidates, want %d", len(candidates.rows)-1, len(visited))
				}
				if &candidates.rows[0] != &storage[0] || candidates.rows[0] != stale {
					t.Fatal("collector did not retain the existing candidate and backing storage")
				}
				source := archiveSource{origin: parts[0].part.origin, sequence: visited[0].Sample.Sequence}
				if !slices.Equal(candidates.sources, []archiveSource{older, source}) {
					t.Fatalf("candidate sources = %+v, want %+v and %+v", candidates.sources, older, source)
				}
				for i, candidate := range candidates.rows[1:] {
					if candidate.source != 1 || candidate.record(0, source.sequence) != visited[i] {
						t.Fatalf("candidate %d = %+v, want source 1 and record %+v", i, candidate, visited[i])
					}
				}
				for _, candidate := range storage[len(candidates.rows):] {
					if candidate != stale {
						t.Fatalf("unpublished candidate = %+v, want stale value %+v", candidate, stale)
					}
				}
				scratch := slices.Repeat([]slotCandidate{stale}, tc.reserved)[:0]
				view.cache.limit = 0
				ctx = context.WithValue(ctx, rollupRecoveryScratchKey{}, &scratch)
				checkError(view.ScanArchiveSamples(ctx, name, 0, first, last, collect))
				if !slices.Equal(got, want) || len(scratch) != 0 || cap(scratch) != tc.reserved {
					t.Fatalf("reused scratch: samples %+v, want %+v; scratch %d/%d",
						got, want, len(scratch), cap(scratch))
				}
				got = nil
			}
			checkError(view.ScanArchiveSamples(ctx, name, 0, first, last, collect))
			if !slices.Equal(got, want) {
				t.Fatalf("first samples %+v, want %+v", got, want)
			}
			if tc.wantErr != "" || tc.reserved != 0 {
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
