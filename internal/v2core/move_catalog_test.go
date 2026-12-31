package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type moveFixture struct {
	path       string
	descriptor v2part.Descriptor
}

func movePart(t *testing.T, source byte, id, order uint64, samples ...sealrollup.Sample) moveFixture {
	t.Helper()
	policy := RollupPolicy{Name: "move.metric", Group: "test", Config: sealrollup.Config{Method: sealrollup.Sum, XFilesFactor: .5, Archives: []sealrollup.Archive{{Step: 1, Count: 100}}}}
	encoded, err := EncodeRollupPolicy(policy)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]Row, len(samples))
	for i, p := range samples {
		rows[i] = Row{ID: id, Time: p.Time, Bits: p.Bits, Seq: uint64(i + 1)}
	}
	r := newCoreRollups()
	plan, err := r.plan(coreSealInput{Batches: []Batch{{ID: id, Order: order, Clock: 1010, Policy: encoded, Points: rows}}})
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Abort()
	if len(plan.Files) != 1 {
		t.Fatalf("files %d", len(plan.Files))
	}
	path := filepath.Join(t.TempDir(), "part.sst")
	d, err := WriteDenseRollupPart(path, plan.Files[0].encoded(), v2part.Provenance{Incarnation: v2part.PartID{source}, Stream: "producer-0"})
	if err != nil {
		t.Fatal(err)
	}
	return moveFixture{path, d}
}
func ingestLiveMovePart(t *testing.T, db *pebble.DB, f moveFixture) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "live.sst")
	if e := os.Link(f.path, path); e != nil {
		t.Fatal(e)
	}
	if e := db.Ingest([]string{path}); e != nil {
		t.Fatal(e)
	}
}
func moveRaw(t *testing.T, index *RollupSnapshot) map[int64]uint64 {
	t.Helper()
	out := map[int64]uint64{}
	e := index.ScanArchive(context.Background(), "move.metric", 0, 0, 100, func(r sealrollup.Record) error { out[r.Sample.Time] = r.Sample.Bits; return nil })
	if e != nil {
		t.Fatal(e)
	}
	return out
}
func moveIndex(t *testing.T, db *pebble.DB, prior *RollupSnapshot) *RollupSnapshot {
	t.Helper()
	snap := db.NewSnapshot()
	t.Cleanup(func() { _ = snap.Close() })
	index, e := NewRollupSnapshot(context.Background(), snap, prior, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	return index
}
func moveSample(time int64, value float64) sealrollup.Sample {
	return sealrollup.Sample{Time: time, Bits: math.Float64bits(value)}
}

func TestCopiedRollupScopesSharePartBinding(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	names := []v2part.ID{"move.metric", "move.other"}
	var batches []Batch
	for i, name := range names {
		id := uint64(i + 1)
		policy, err := EncodeRollupPolicy(RollupPolicy{Name: name, Group: "test", Config: sealrollup.Config{
			Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 100}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, Batch{ID: id, Order: id, Clock: 1010, Policy: policy,
			Points: []Row{{ID: id, Time: 1000, Bits: math.Float64bits(float64(id)), Seq: 1}}})
	}
	plan, err := newCoreRollups().plan(coreSealInput{Batches: batches})
	if err != nil {
		t.Fatal(err)
	}
	defer plan.Abort()
	if len(plan.Files) != 1 {
		t.Fatalf("want one physical part, got %d", len(plan.Files))
	}
	path := filepath.Join(t.TempDir(), "multi-shard.sst")
	d, err := WriteDenseRollupPart(path, plan.Files[0].encoded(), v2part.Provenance{Incarnation: v2part.PartID{1}, Stream: "donor"})
	if err != nil {
		t.Fatal(err)
	}
	if len(d.VShards) != len(names) {
		t.Fatalf("want independent scopes, got %v", d.VShards)
	}
	if _, err := InstallCopiedPart(t.Context(), db, dir, path, d); err != nil {
		t.Fatal(err)
	}
	index := moveIndex(t, db, nil)
	var bindings []*partImport
	for _, name := range names {
		metric := index.metrics[string(name)]
		if metric == nil {
			t.Fatalf("copied metric %s is missing", name)
		}
		parts := index.metricParts(string(name), metric)
		if len(parts) != 1 || parts[0].part.imported == nil {
			t.Fatalf("expected a copied scope for %s, got %v", name, parts)
		}
		bindings = append(bindings, parts[0].part.imported)
	}
	if bindings[0] != bindings[1] {
		t.Fatal("one physical part retained multiple decoded bindings")
	}
}

func TestMoveCachedCopiedOnlyBecomesLive(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1))
	if _, err = InstallCopiedPart(context.Background(), db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	before := moveIndex(t, db, nil)
	if moveRaw(t, before)[1000] != math.Float64bits(1) {
		t.Fatal("missing donor-only cache fixture")
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 1, moveSample(1000, 2)))
	if moveRaw(t, moveIndex(t, db, before))[1000] != math.Float64bits(2) {
		t.Fatal("copied-only cached generation masked live intake")
	}
	if moveRaw(t, before)[1000] != math.Float64bits(1) {
		t.Fatal("old copied-only snapshot changed")
	}
}

func TestCopiedArchiveScanWithAndWithoutExternalPart(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(filepath.Join(dir, "manifest"), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Set(rollupDirectoryKey, []byte(dir), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1), sealrollup.Sample{Time: 1001, Bits: 0x8000000000000000})
	if _, err := InstallCopiedPart(ctx, db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	before := moveIndex(t, db, nil)
	t.Run("range starts inside copied run", func(t *testing.T) {
		var got []sealrollup.Sample
		err := before.ScanArchiveSamples(t.Context(), "move.metric", 0, 1, 2, func(sample sealrollup.Sample) error {
			got = append(got, sample)
			return nil
		})
		if err != nil || len(got) != 1 || got[0].Time != 1001 || got[0].Bits != 0x8000000000000000 {
			t.Fatalf("copied range = %+v, %v", got, err)
		}
	})
	t.Run("new pin includes the external part", func(t *testing.T) {
		live := movePart(t, 2, 7, 2, moveSample(1002, 2))
		parts := filepath.Join(dir, "parts")
		if err := os.Mkdir(parts, 0700); err != nil {
			t.Fatal(err)
		}
		d := live.descriptor
		if err := os.Link(live.path, filepath.Join(parts, hex.EncodeToString(d.SHA256[:])+".sst")); err != nil {
			t.Fatal(err)
		}
		value, err := d.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Set(partBinding(sealedPartPrefix, d.SHA256), value, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
		after := moveIndex(t, db, before)
		if got := moveRaw(t, after); len(got) != 3 || got[1001] != 0x8000000000000000 || got[1002] != math.Float64bits(2) {
			t.Fatalf("mixed archive = %x", got)
		}
		if got := moveRaw(t, before); len(got) != 2 || got[1001] != 0x8000000000000000 {
			t.Fatalf("pinned copied archive = %x", got)
		}
	})
}

func TestColdArchiveSamplesAlternateOrigins(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Set(rollupDirectoryKey, []byte(dir), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1), moveSample(1001, 99), sealrollup.Sample{Time: 1002, Bits: 1 << 63})
	if _, err := InstallCopiedPart(t.Context(), db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	const name = "move.metric"
	prior := moveIndex(t, db, nil)
	if err := prior.ScanArchiveSamples(t.Context(), name, 0, 0, 4, func(sealrollup.Sample) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 1, moveSample(1001, 2), moveSample(1003, 3)))
	view := moveIndex(t, db, nil)
	replayed := moveIndex(t, db, prior)
	var cold, warm []sealrollup.Sample
	for _, out := range []*[]sealrollup.Sample{&cold, &warm} {
		err := view.ScanArchiveSamples(t.Context(), name, 0, 0, 4, func(sample sealrollup.Sample) error {
			*out = append(*out, sample)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	want := []sealrollup.Sample{
		{Time: 1000, Bits: math.Float64bits(1), Sequence: 100},
		{Time: 1001, Bits: math.Float64bits(2), Sequence: 1},
		{Time: 1002, Bits: 1 << 63, Sequence: 100},
		{Time: 1003, Bits: math.Float64bits(3), Sequence: 1},
	}
	var winners []sealrollup.Sample
	var sources []archiveSource
	err = view.scanArchiveParts(t.Context(), name, 0, 0, 4, func(row sealrollup.Record, origin partOrigin) error {
		sources = append(sources, archiveSource{origin, row.Sample.Sequence})
		row.Sample.Sequence = row.Order
		winners = append(winners, row.Sample)
		return nil
	})
	copied := archiveSource{
		origin:   partOrigin{Class: CopiedPart, Incarnation: donor.descriptor.Source.Incarnation, Stream: donor.descriptor.Source.Stream},
		sequence: donor.descriptor.Source.Seq,
	}
	if err != nil || !slices.Equal(winners, want) ||
		len(sources) != 4 || sources[0] != copied || sources[1].origin.Class != LivePart ||
		sources[2] != copied || sources[3] != sources[1] {
		t.Fatalf("winners = %+v, sources = %+v, error = %v; want %+v", winners, sources, err, want)
	}
	if !slices.Equal(cold, want) || !slices.Equal(warm, want) {
		t.Fatalf("cold = %+v, warm = %+v, want %+v", cold, warm, want)
	}
	var replayedWinners []sealrollup.Sample
	err = replayed.ScanArchiveSamples(t.Context(), name, 0, 0, 4, func(sample sealrollup.Sample) error {
		replayedWinners = append(replayedWinners, sample)
		return nil
	})
	if err != nil || !slices.Equal(replayedWinners, want) {
		t.Fatalf("replayed with copied history = %+v, %v; want %+v", replayedWinners, err, want)
	}
}

func TestWrappedArchiveSamplesReuseCopiedPredecessor(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Set(rollupDirectoryKey, []byte(dir), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1), sealrollup.Sample{Time: 1001, Bits: 1 << 63},
		moveSample(1002, 2), moveSample(1003, 3), moveSample(1004, 4))
	if _, err := InstallCopiedPart(ctx, db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 1, moveSample(1000, 10), moveSample(1004, 40)))
	view := moveIndex(t, db, nil)
	const name = "move.metric"
	var got []sealrollup.Sample
	visit := func(sample sealrollup.Sample) error {
		got = append(got, sample)
		return nil
	}
	for _, pass := range []string{"cold", "warm"} {
		got = got[:0]
		if err := view.ScanWrappedRawArchiveSamples(ctx, name, 4, 2, visit); err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 || got[0].Time != 1004 || got[0].Bits != math.Float64bits(40) ||
			got[1].Time != 1000 || got[1].Bits != math.Float64bits(10) ||
			got[2].Time != 1001 || got[2].Bits != 1<<63 {
			t.Fatalf("%s wrapped winners = %+v", pass, got)
		}
	}
	if view.cache.count != 2 || len(view.cache.entries[archiveRange{name, 0, 4, 100}]) != 1 ||
		len(view.cache.entries[archiveRange{name, 0, 0, 2}]) != 1 {
		t.Fatal("wrapped read did not publish the two ordinary range entries")
	}
	got = got[:0]
	if err := view.ScanArchiveSamples(ctx, name, 0, 1, 3, visit); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Time != 1001 || got[0].Bits != 1<<63 || got[1].Time != 1002 {
		t.Fatalf("interior of copied block = %+v", got)
	}
}

func TestMoveRangeCacheReusesMixedOrigins(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1), moveSample(1001, 1))
	if _, err := InstallCopiedPart(ctx, db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 1, moveSample(1000, 2)))
	before := moveIndex(t, db, nil)
	if got := moveRaw(t, before); len(got) != 2 || got[1000] != math.Float64bits(2) || got[1001] != math.Float64bits(1) {
		t.Fatalf("mixed-origin cache fixture: %x", got)
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 2, moveSample(1002, 3)))
	index := moveIndex(t, db, before)
	want := []partOrigin{
		{Class: LivePart},
		{Class: CopiedPart, Incarnation: donor.descriptor.Source.Incarnation, Stream: donor.descriptor.Source.Stream},
		{Class: LivePart},
	}
	i := 0
	err = index.scanArchiveParts(ctx, "move.metric", 0, 0, 100, func(r sealrollup.Record, origin partOrigin) error {
		if i >= len(want) || r.Sample.Time != int64(1000+i) || origin != want[i] {
			t.Fatalf("winner %d: record %+v, origin %+v", i, r, origin)
		}
		i++
		return nil
	})
	if err != nil || i != len(want) {
		t.Fatalf("read %d winners: %v", i, err)
	}
}

func TestMoveScanChecksOriginVisibilityAcrossCache(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	donor := movePart(t, 1, 99, 100, moveSample(1000, 1))
	if _, err := InstallCopiedPart(t.Context(), db, dir, donor.path, donor.descriptor); err != nil {
		t.Fatal(err)
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 1, moveSample(1001, 2)))
	before := moveIndex(t, db, nil)
	if got := moveRaw(t, before); len(got) != 2 || got[1000] != math.Float64bits(1) || got[1001] != math.Float64bits(2) {
		t.Fatalf("mixed-origin fixture: %x", got)
	}

	origin := partOrigin{Class: CopiedPart, Incarnation: donor.descriptor.Source.Incarnation, Stream: donor.descriptor.Source.Stream}
	for _, path := range []struct {
		name  string
		prior *RollupSnapshot
	}{{"first", nil}, {"warm", before}} {
		t.Run(path.name, func(t *testing.T) {
			for _, tt := range []struct {
				name         string
				setMetadata  func(*snapshotMetric, *snapshotMove)
				donorVisible bool
			}{
				{"expired", func(_ *snapshotMetric, move *snapshotMove) {
					meta := move.origins[origin]
					meta.Expired = true
					move.origins[origin] = meta
				}, false},
				{"receiver reset", func(m *snapshotMetric, _ *snapshotMove) {
					m.latest.meta.ResetOrder = 1
				}, false},
				{"missing origin", func(_ *snapshotMetric, move *snapshotMove) {
					delete(move.origins, origin)
				}, true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					after := moveIndex(t, db, path.prior)
					m := after.metrics["move.metric"]
					move := after.moves[m]
					if _, ok := move.origins[origin]; !ok || !move.copied || m == before.metrics["move.metric"] {
						t.Fatal("expected a fresh copied-history directory")
					}
					// Model metadata from the consuming directory before its first scan.
					tt.setMetadata(m, move)

					got := moveRaw(t, after)
					want := map[int64]uint64{1001: math.Float64bits(2)}
					if tt.donorVisible {
						want[1000] = math.Float64bits(1)
					}
					if !maps.Equal(got, want) {
						t.Fatalf("visible records: got %x, want %x", got, want)
					}
					samples := make(map[int64]uint64)
					err := after.ScanArchiveSamples(t.Context(), "move.metric", 0, 0, 100, func(p sealrollup.Sample) error {
						samples[p.Time] = p.Bits
						return nil
					})
					if err != nil || !maps.Equal(samples, want) {
						t.Fatalf("visible cached samples: got %x, want %x: %v", samples, want, err)
					}
				})
			}
		})
	}
	if got := moveRaw(t, before); len(got) != 2 || got[1000] != math.Float64bits(1) {
		t.Fatalf("prior move state changed: %x", got)
	}
}

func TestMoveRecordVisibilityReset(t *testing.T) {
	live, donor := partOrigin{Class: LivePart}, partOrigin{Class: CopiedPart}
	legacy := metricMetadata{Version: 3, ResetOrder: 5}
	current := metricMetadata{Version: 4, ResetOrder: 5}
	expired := metricMetadata{Version: 4, Expired: true}
	copied := &snapshotMove{copied: true, origin: live, origins: map[partOrigin]sourceMetadata{
		live:  {metricMetadata: current},
		donor: {metricMetadata: legacy},
	}}
	for _, tt := range []struct {
		name       string
		move       *snapshotMove
		latest     metricMetadata
		origin     partOrigin
		seq, order uint64
		visible    bool
	}{
		{"missing entry legacy order at reset", nil, legacy, live, 50, 5, false},
		{"nil entry legacy order after reset", nil, legacy, live, 1, 6, true},
		{"missing entry expired", nil, expired, live, 50, 50, false},
		{"noncopied sequence at reset", &snapshotMove{}, current, live, 5, 50, false},
		{"donor order at reset", copied, metricMetadata{}, donor, 50, 5, false},
		{"donor order after reset", copied, metricMetadata{}, donor, 1, 6, true},
		{"local sequence at reset", copied, current, live, 5, 50, false},
		{"local sequence after reset", copied, current, live, 6, 1, true},
		{"local reset masks donor history", copied, current, donor, 50, 50, false},
		{"missing origin retains zero-value metadata", copied, expired, partOrigin{Class: CopiedPart, Stream: "absent"}, 0, 1, true},
		{"missing origin uses zero-order boundary", copied, metricMetadata{}, partOrigin{Class: CopiedPart, Stream: "absent"}, 50, 0, false},
		{"local reset also masks missing donor", copied, current, partOrigin{Class: CopiedPart, Stream: "absent"}, 50, 50, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := &snapshotMetric{latest: readMetricState{meta: tt.latest}}
			meta := tt.move.recordMetadata(m, tt.origin)
			if got := meta.recordVisible(tt.seq, tt.order); got != tt.visible {
				t.Fatalf("recordVisible = %t, want %t", got, tt.visible)
			}
		})
	}
}

func TestMoveCatalogCopiedPrecedenceAndRepair(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = db.Close() })
	// Independent IDs and radically different counters must not decide precedence.
	stale := movePart(t, 1, 99, 100, moveSample(1000, 1))
	live := movePart(t, 2, 7, 1, moveSample(1000, 2))
	ingestLiveMovePart(t, db, live)
	before := moveIndex(t, db, nil)
	if moveRaw(t, before)[1000] != math.Float64bits(2) {
		t.Fatal("bad live fixture")
	}
	install := func(f moveFixture) {
		t.Helper()
		b, e := os.ReadFile(f.path)
		if e != nil {
			t.Fatal(e)
		}
		old := sha256.Sum256(b)
		added, e := InstallCopiedPart(ctx, db, dir, f.path, f.descriptor)
		if e != nil || !added {
			t.Fatalf("install %v %v", added, e)
		}
		b, e = os.ReadFile(f.path)
		if e != nil || sha256.Sum256(b) != old {
			t.Fatal("copied bytes changed")
		}
		added, e = InstallCopiedPart(ctx, db, dir, f.path, f.descriptor)
		if e != nil || added {
			t.Fatalf("retry %v %v", added, e)
		}
	}
	install(stale)
	after := moveIndex(t, db, before)
	if moveRaw(t, after)[1000] != math.Float64bits(2) {
		t.Fatal("stale copy rolled B back")
	}
	missing := movePart(t, 1, 99, 101, moveSample(1001, 3), sealrollup.Sample{Time: 1002, Bits: 0x7ff8000000000042}, sealrollup.Sample{Time: 1003, Bits: 1 << 63})
	install(missing)
	repaired := moveIndex(t, db, after)
	got := moveRaw(t, repaired)
	if got[1001] != math.Float64bits(3) || got[1002] != 0x7ff8000000000042 || got[1003] != 1<<63 {
		t.Fatalf("fresh-slot repair/bits %x", got)
	}
	metric := repaired.metrics["move.metric"]
	for range 2 {
		seen := 0
		err := repaired.scanArchiveParts(ctx, "move.metric", 0, 0, 100, func(r sealrollup.Record, got partOrigin) error {
			want := repaired.metricOrigin(metric)
			if r.Sample.Time != 1000 {
				want = partOrigin{Class: CopiedPart, Incarnation: missing.descriptor.Source.Incarnation, Stream: missing.descriptor.Source.Stream}
			}
			if got != want {
				t.Errorf("slot %d origin = %+v, want %+v", r.Slot, got, want)
			}
			seen++
			return nil
		})
		if err != nil || seen != 4 {
			t.Fatalf("read %d winners: %v", seen, err)
		}
	}
	// A dropped overwrite of an occupied slot deliberately remains as B saw it.
	correction := movePart(t, 1, 99, 102, moveSample(1000, 3))
	install(correction)
	if moveRaw(t, moveIndex(t, db, repaired))[1000] != math.Float64bits(2) {
		t.Fatal("drop semantics changed")
	}
	ingestLiveMovePart(t, db, movePart(t, 2, 7, 2, moveSample(1000, 4)))
	late := movePart(t, 1, 99, 103, moveSample(1000, 3))
	install(late)
	newest := moveIndex(t, db, repaired)
	got = moveRaw(t, newest)
	if got[1000] != math.Float64bits(4) {
		t.Fatal("later copy rolled B-only intake back")
	}
	if moveRaw(t, before)[1000] != math.Float64bits(2) {
		t.Fatal("pinned snapshot changed")
	}
	if e := db.Compact([]byte{'G'}, []byte{'H'}, true); e != nil {
		t.Fatal(e)
	}
	compacted := moveIndex(t, db, nil)
	if moveRaw(t, compacted)[1000] != math.Float64bits(4) {
		t.Fatal("compaction lost precedence")
	}
	snap := db.NewSnapshot()
	defer snap.Close()
	count := 0
	if e := ScanRollups(snap, func(_ RollupPolicy, m RollupMetadata, rs []sealrollup.Record) error {
		count++
		if m.ID != 7 || m.Frontier.Order != 2 {
			t.Fatalf("metadata compared donor order: %+v", m)
		}
		for _, r := range rs {
			if r.Archive == 0 && got[r.Sample.Time] != r.Sample.Bits {
				t.Fatal("scan/seek disagree")
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if count != 1 {
		t.Fatalf("metrics %d", count)
	}
	if _, _, e := recoverCoreRollups(db); e == nil || !strings.Contains(e.Error(), "adoption") {
		t.Fatalf("unadopted writable recovery allowed: %v", e)
	}
}

func TestMoveCatalogRejectsCorruptionAndReclassification(t *testing.T) {
	dir := t.TempDir()
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	ctx := context.Background()
	f := movePart(t, 1, 1, 1, moveSample(1000, 1))
	ingestLiveMovePart(t, db, f)
	if _, e = InstallCopiedPart(ctx, db, dir, f.path, f.descriptor); e == nil {
		t.Fatal("reclassified live bytes")
	}
	bad := movePart(t, 1, 1, 2, moveSample(1001, 2))
	body, _ := os.ReadFile(bad.path)
	body[len(body)/2] ^= 1
	if e = os.WriteFile(bad.path, body, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = InstallCopiedPart(ctx, db, dir, bad.path, bad.descriptor); e == nil {
		t.Fatal("accepted corrupt bytes")
	}
	found, e := hasCopiedParts(db)
	if e != nil || found {
		t.Fatalf("failed copy published catalog: %v %v", found, e)
	}
}

func TestMoveCatalogRejectsUnrelatedDonorOrders(t *testing.T) {
	dir := t.TempDir()
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	for _, source := range []byte{1, 3} {
		f := movePart(t, source, 1, 100, moveSample(1000, float64(source)))
		if _, e = InstallCopiedPart(context.Background(), db, dir, f.path, f.descriptor); e != nil {
			t.Fatal(e)
		}
	}
	snap := db.NewSnapshot()
	defer snap.Close()
	_, e = NewRollupSnapshot(context.Background(), snap, nil, nil, nil)
	if e == nil || !strings.Contains(e.Error(), "incomparable") {
		t.Fatalf("compared unrelated source orders: %v", e)
	}
}

func TestMoveCatalogPersistedBindingIsExact(t *testing.T) {
	dir := t.TempDir()
	db, e := pebble.Open(dir, &pebble.Options{})
	if e != nil {
		t.Fatal(e)
	}
	f := movePart(t, 1, 1, 1, moveSample(1000, 1))
	if _, e = InstallCopiedPart(context.Background(), db, dir, f.path, f.descriptor); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	db, e = pebble.Open(dir, &pebble.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	snap := db.NewSnapshot()
	defer snap.Close()
	index, e := NewRollupSnapshot(context.Background(), snap, nil, nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	if moveRaw(t, index)[1000] != math.Float64bits(1) {
		t.Fatal("restart lost copy")
	}
	altered := f.descriptor
	altered.SHA256[0] ^= 1
	if _, e = InstallCopiedPart(context.Background(), db, dir, f.path, altered); e == nil {
		t.Fatal("same UUID accepted different checksum")
	}
	it, e := db.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if e != nil {
		t.Fatal(e)
	}
	defer it.Close()
	if !it.First() {
		t.Fatal("missing binding")
	}
	var binding partImport
	if e = json.Unmarshal(it.Value(), &binding); e != nil {
		t.Fatal(e)
	}
	b, _ := binding.Descriptor.MarshalBinary()
	want, _ := f.descriptor.MarshalBinary()
	if !bytes.Equal(b, want) {
		t.Fatal("descriptor changed")
	}
}

func TestMoveCrossBoundaryRollupRebuild(t *testing.T) {
	for _, method := range []sealrollup.Method{sealrollup.Sum, sealrollup.Average, sealrollup.Last, sealrollup.First, sealrollup.Min, sealrollup.Max} {
		t.Run(string(rune('0'+method)), func(t *testing.T) {
			policy := RollupPolicy{Name: "move.metric", Group: "test", Config: sealrollup.Config{Method: method, XFilesFactor: .5, Archives: []sealrollup.Archive{{Step: 1, Count: 100}, {Step: 10, Count: 100}}}}
			// A has the prefix, B the suffix, so neither partial coarse value is correct.
			all := []sealrollup.Record{}
			for i := int64(0); i < 10; i++ {
				p := moveSample(1000+i, float64(i+1))
				order := uint64(100)
				if i >= 5 {
					order = 1
				}
				p.Sequence = order
				all = append(all, sealrollup.Record{Delta: sealrollup.Delta{Archive: 0, Slot: p.Time % 100, Order: order, Sample: p}})
			}
			// This intentionally wrong existing partial must be replaced, not accumulated.
			all = append(all, sealrollup.Record{Delta: sealrollup.Delta{Archive: 1, Slot: 0, Order: 1, Sample: moveSample(1000, 40)}, Kind: sealrollup.KindMat})
			var versions []sealrollup.Record
			for _, r := range all {
				var binding *partImport
				if r.Order == 100 {
					binding = &partImport{BaseOrder: 100, Descriptor: v2part.Descriptor{Source: v2part.Provenance{MinOrder: 100}}}
				}
				if err := moveVersionRecord(&r, binding); err != nil {
					t.Fatal(err)
				}
				versions = append(versions, r)
			}
			var got []sealrollup.Record
			meta := metricMetadata{Version: 3}
			meta.Frontier.Order, meta.Frontier.MaxTime = 1, 1009
			err := windowRecords(policy.Config, meta, 1, 0, 100, nil, func(out []sealrollup.Version, l int, first, last int64, from uint64) ([]sealrollup.Version, error) {
				for _, r := range versions {
					if r.Archive == l && r.Slot >= first && r.Slot < last {
						out = append(out, r.Version())
					}
				}
				return out, nil
			}, func(r sealrollup.Record) error { got = append(got, r); return nil }, true)
			if err != nil {
				t.Fatal(err)
			}
			expectedBits := map[sealrollup.Method]uint64{sealrollup.Sum: math.Float64bits(55), sealrollup.Average: math.Float64bits(5.5), sealrollup.Last: math.Float64bits(10), sealrollup.First: math.Float64bits(1), sealrollup.Min: math.Float64bits(1), sealrollup.Max: math.Float64bits(10)}[method]

			count := 0
			for _, r := range got {
				if r.Archive == 0 {
					orig := all[int(r.Sample.Time-1000)]
					if r != orig {
						t.Fatal("rebuild changed winning raw bits/order")
					}
				} else {
					count++
					if r.Sample.Time != 1000 || r.Slot != 0 || r.Sample.Bits != expectedBits || r.Order != moveLiveOrder+1 {
						t.Fatalf("coarse mismatch got %+v want bits %x", r, expectedBits)
					}
				}
			}
			if count != 1 {
				t.Fatalf("coarse count %d", count)
			}
		})
	}
}

func hasCopiedParts(db *pebble.DB) (bool, error) {
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return false, err
	}
	found := it.First()
	return found, errors.Join(it.Error(), it.Close())
}
