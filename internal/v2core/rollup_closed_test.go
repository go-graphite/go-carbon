package v2core

import (
	"math"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestFineHistorySettled(t *testing.T) {
	c := sealrollup.Config{Archives: []sealrollup.Archive{{Step: 2, Count: 10}, {Step: 10, Count: 20}}}
	coverage := func(lo, hi, clock int64, order uint64) *readPartMetric {
		d := &v2part.Descriptor{
			Source:   v2part.Provenance{MaxOrder: order},
			Coverage: v2part.Coverage{MinTime: lo, MaxTime: hi, MinClock: clock, MinExpiry: hi},
		}
		return &readPartMetric{part: &readPart{descriptor: d}}
	}
	direct := sealrollup.Version{Archive: 1, Time: 100, Order: sealrollup.Tick(7, 1), Upto: sealrollup.Tick(7, 1)}
	deleted := sealrollup.Version{Archive: 1, Time: 100, Order: direct.Order, Upto: direct.Upto, None: true}
	before, after := coverage(100, 103, 120, 6), coverage(104, 115, 124, 7)
	for _, tc := range []struct {
		name   string
		parts  []*readPartMetric
		top    []sealrollup.Version
		newest int64
		want   bool
	}{
		{"wrapped fine slots outside the parent interval", []*readPartMetric{coverage(180, 184, 200, 7)}, nil, 184, true},
		{"window straddles two covered parts", []*readPartMetric{before, after}, []sealrollup.Version{direct}, 154, true},
		{"late correction can replace the coarse value", []*readPartMetric{before, coverage(104, 115, 124, 8)}, []sealrollup.Version{direct}, 154, false},
		{"retention cut through the window", []*readPartMetric{coverage(124, 154, 125, 8)}, nil, 154, false},
		{"absence marker does not certify a value", []*readPartMetric{before, after}, []sealrollup.Version{deleted}, 154, false},
		{"newest window stays open", []*readPartMetric{before, after}, []sealrollup.Version{direct}, 109, false},
		{"unknown clock preserves history", []*readPartMetric{coverage(180, 184, 0, 7)}, nil, 184, false},
		{"coarse slot aliases a newer epoch", []*readPartMetric{before, coverage(304, 315, 324, 7)}, []sealrollup.Version{direct}, 354, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fineHistorySettled(c, tc.parts, tc.top, 10, 11, tc.newest, false); got != tc.want {
				t.Fatalf("settled = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCoarseWindowLateCorrectionAndReset(t *testing.T) {
	t.Setenv("CORE_MERGE_WORKERS", "0")
	e := mergeFixture(t, t.TempDir(), nil)
	defer e.close()
	o := e.owners[0]
	policy, raw := rollupTestPolicy(t, "closed.metric", "2s:20,10s:200", sealrollup.Last, 0)
	digest, err := sealrollup.PolicyDigest(policy.Config)
	if err != nil {
		t.Fatal(err)
	}
	write := func(seq uint64, reset uint64, records ...sealrollup.Record) {
		t.Helper()
		o.partSource.Seq = seq
		meta := RollupMetadata{Version: 4, ID: 7, Policy: raw, Revision: seq, ResetOrder: reset, LastUpdate: 124e9,
			Frontier: sealrollup.Frontier{Order: seq, MaxTime: 154, Policy: digest}}
		installMergeRecords(t, o, byte(seq), []RollupMetadata{meta}, [][]sealrollup.Record{records})
	}
	sample := func(stamp int64, value float64, order uint64) sealrollup.Sample {
		return sealrollup.Sample{Time: stamp, Bits: math.Float64bits(value), Sequence: order}
	}
	read := func(want ...sealrollup.Sample) {
		t.Helper()
		index := moveIndex(t, o.db, nil)
		var got []sealrollup.Sample
		err := index.ScanArchiveSamples(t.Context(), string(policy.Name), 1, 10, 11, func(p sealrollup.Sample) error {
			got = append(got, p)
			return nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("coarse samples = %v, err = %v, want %v", got, err, want)
		}
	}
	direct := sealrollup.Record{Delta: sealrollup.Delta{Archive: 1, Slot: 10, Order: 1, Sample: sample(100, 17, 1)}}
	olderFine := sealrollup.Record{Delta: sealrollup.Delta{Slot: 1, Order: 1, Sample: sample(102, 5, 1)}}
	write(1, 0, direct, olderFine)
	read(sample(100, 17, 1))

	// A correction arriving in another part reopens the logical window.
	correction := sealrollup.Record{Delta: sealrollup.Delta{Slot: 2, Order: 2, Sample: sample(104, 23, 2)}, Correction: true}
	write(2, 0, correction)
	read(sample(100, 23, 2))

	// Reset visibility takes precedence over coverage held by older parts.
	write(3, 3)
	read()
}
