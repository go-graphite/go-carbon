package prompart

import (
	"math"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestMoveInventoryPreservesPrometheusOverlap(t *testing.T) {
	importBlock := func(last byte, values ...pointBits) BatchImportReport {
		t.Helper()
		source := writeSourceBlockID(t, ulid.ULID{15: last}, blockBounds{0, 60}, []testSeries{{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "counter"}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), values...)},
		}}, nil)
		root := t.TempDir()
		r, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: source, Root: root, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	base := importBlock(1, pointBits{10, math.Float64bits(1)}, pointBits{20, math.Float64bits(5)}, pointBits{30, math.Float64bits(4)})
	donor := importBlock(2, pointBits{10, math.Float64bits(9)}, pointBits{20, math.Float64bits(5)}, pointBits{40, math.Float64bits(8)})
	adopted := filepath.Join(t.TempDir(), "prom")
	if err := WriteMoveInventory(t.Context(), base.Inventory, donor.Inventory, adopted); err != nil {
		t.Fatal(err)
	}
	withRetry := filepath.Join(t.TempDir(), "prom")
	if err := WriteMoveInventory(t.Context(), adopted, donor.Inventory, withRetry); err != nil {
		t.Fatal(err)
	}
	for root, want := range map[string][]float64{
		base.Inventory: {1, 5, 4}, donor.Inventory: {9, 5, 8}, adopted: {9, 5, 4, 8}, withRetry: {9, 5, 4, 8},
	} {
		r := openTestReader(t, root, ReaderOptions{})
		rows, err := r.Select(t.Context(), prom.SelectRequest{Tenant: testTenant, Start: 0, End: 60})
		if err != nil || len(rows) != 1 {
			t.Fatalf("read %s: %v %v", root, rows, err)
		}
		var values []float64
		for _, sample := range rows[0].Samples {
			values = append(values, sample.Value)
		}
		if !reflect.DeepEqual(values, want) {
			t.Fatalf("read %s: %v want %v", root, values, want)
		}
	}
	conflictingID := importBlock(1, pointBits{10, math.Float64bits(99)})
	if err := WriteMoveInventory(t.Context(), base.Inventory, conflictingID.Inventory, filepath.Join(t.TempDir(), "prom")); err == nil {
		t.Fatal("accepted different content under a committed block ID")
	}
}
