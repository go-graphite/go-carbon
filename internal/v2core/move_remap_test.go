package v2core

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestMoveVersionRecordRemap(t *testing.T) {
	t.Parallel()
	copied := &partImport{
		BaseOrder:  28,
		Descriptor: v2part.Descriptor{Source: v2part.Provenance{MinOrder: 20}},
	}
	implicitBase := &partImport{Descriptor: copied.Descriptor}
	for _, tc := range []struct {
		name      string
		binding   *partImport
		kind      sealrollup.Kind
		order     uint64
		upto      uint64
		wantOrder uint64
		wantUpto  uint64
	}{
		{"copied old bound", copied, sealrollup.KindMat, 22, sealrollup.Tick(9, 3), 30, sealrollup.Tick(17, 3)},
		{"copied absence", copied, sealrollup.KindNone, 22, sealrollup.Tick(9, 2), 30, sealrollup.Tick(17, 2)},
		{"copied implicit base", implicitBase, sealrollup.KindGhost, 22, 0, 22, 0},
		{"live upper edge", nil, sealrollup.KindMat, moveLiveOrder - 1, sealrollup.Tick(9, 3), 2*moveLiveOrder - 1, sealrollup.Tick(moveLiveOrder+9, 3)},
		{"live zero order", nil, sealrollup.KindRaw, 0, 0, 0, 0},
		{"copied upper edge", copied, sealrollup.KindRaw, moveLiveOrder - 9, 0, moveLiveOrder - 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := sealrollup.Record{
				Delta: sealrollup.Delta{Archive: 4, Slot: 9, Order: tc.order, Sample: sealrollup.Sample{Time: 1000, Bits: 0x7ff8000000000042}},
				Kind:  tc.kind, Upto: tc.upto, Correction: true,
			}
			want := r
			want.Order, want.Sample.Sequence, want.Upto = tc.wantOrder, tc.wantOrder, tc.wantUpto
			if err := moveVersionRecord(&r, tc.binding); err != nil || r != want {
				t.Fatalf("remap = %+v, %v; want %+v", r, err, want)
			}
		})
	}
}

func TestMoveVersionRecordRejectsOverflow(t *testing.T) {
	t.Parallel()
	copied := &partImport{
		BaseOrder:  28,
		Descriptor: v2part.Descriptor{Source: v2part.Provenance{MinOrder: 20}},
	}
	invalid := &partImport{BaseOrder: 19, Descriptor: copied.Descriptor}
	for _, tc := range []struct {
		name    string
		binding *partImport
		order   uint64
		upto    uint64
		want    string
	}{
		{"input order", nil, moveLiveOrder, 0, "move version order exhausted"},
		{"input bound", nil, 1, sealrollup.Tick(moveLiveOrder, 3), "move version order exhausted"},
		{"copied order", copied, moveLiveOrder - 8, 0, "copied version order exhausted"},
		{"copied bound", copied, 22, sealrollup.Tick(moveLiveOrder-8, 3), "copied version order exhausted"},
		{"invalid base", invalid, 22, 0, "copied version order exhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := sealrollup.Record{Delta: sealrollup.Delta{Order: tc.order}, Upto: tc.upto}
			if err := moveVersionRecord(&r, tc.binding); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("remap error = %v; want %q", err, tc.want)
			}
		})
	}
}

func TestMoveCoarseWindowParity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := adoptConfig()
	cfg.DeferMerges = true
	e, err := Open(t.TempDir(), cfg, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	const name = "move.metric"
	policy := adoptPolicy(t, sealrollup.Sum)
	adoptLive(t, e, policy, 1, 1, moveSample(1000, 20), moveSample(1005, 6), moveSample(1006, 7), moveSample(1007, 8), moveSample(1008, 9), moveSample(1009, 10))
	_, donor := moveVersionDonors(t, policy)
	prepared, err := PrepareMove(ctx, t.TempDir(), []MovePart{donor})
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	if err := e.AdoptMove(ctx, prepared, map[string]uint64{name: writerID(t, e.identities, 7, policy)}, 1010); err != nil {
		t.Fatal(err)
	}
	snapshot := e.DBs()[0].NewSnapshot()
	defer snapshot.Close()
	view, err := NewRollupSnapshot(ctx, snapshot, nil, e.identities, nil)
	if err != nil {
		t.Fatal(err)
	}
	metric := view.metrics[name]
	if metric == nil || view.moves[metric] == nil || view.moves[metric].authority == nil || len(view.moves[metric].authority.Coarse) == 0 {
		t.Fatal("fixture needs copied parts with coarse-window authority")
	}
	var live, copied bool
	err = view.eachPartRecord(ctx, name, metric, view.metricParts(name, metric), 0, 40, 41, true, nil, func(r sealrollup.Record, origin partOrigin) error {
		if r.Sample.Time == 1000 {
			switch origin.Class {
			case LivePart:
				live = r.Order == moveLiveOrder+1 && r.Sample.Bits == math.Float64bits(20)
			case CopiedPart:
				copied = r.Order < moveLiveOrder && r.Sample.Bits == math.Float64bits(1)
			}
		}
		return nil
	})
	if err != nil || !live || !copied {
		t.Fatalf("mixed-origin version range: live=%v copied=%v error=%v", live, copied, err)
	}
	var coarse []sealrollup.Record
	err = view.ScanArchive(ctx, name, 1, 0, 24, func(r sealrollup.Record) error {
		coarse = append(coarse, r)
		return nil
	})
	// These records are pinned from the by-value remap on the same fixture.
	want := []sealrollup.Record{
		{Delta: sealrollup.Delta{Archive: 1, Slot: 3, Order: 2, Sample: sealrollup.Sample{Time: 990, Bits: math.Float64bits(15), Sequence: 2}}},
		{Delta: sealrollup.Delta{Archive: 1, Slot: 4, Order: 1, Sample: sealrollup.Sample{Time: 1000, Bits: math.Float64bits(74), Sequence: 1}}, Kind: sealrollup.KindMat, Upto: sealrollup.Tick(1, 0)},
	}
	if err != nil || !slices.Equal(coarse, want) {
		t.Fatalf("coarse windows = %+v, %v; want %+v", coarse, err, want)
	}
	t.Logf("COARSE_PARITY %+v", coarse)
}
