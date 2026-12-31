package prompart

import (
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestNativeSelectSourceChunksKeepsOverlappingPayload(t *testing.T) {
	r := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = r.Close() })
	head, count, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		"tenant": {{
			Name: string(prom.AppendValidatedName(nil, "tenant", "metric", nil)),
			Data: []points.Point{{Timestamp: 100, Value: 1}, {Timestamp: 300, Value: 2}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.AppendFloatHead(head)
	query := prom.SelectRequest{Tenant: "tenant", Start: 200, End: 200}
	check := func() []byte {
		t.Helper()
		rows, _, err := r.SelectSourceChunks(t.Context(), query, prom.QueryLimits{}, 0)
		if err != nil || len(rows) != 1 || len(rows[0].Chunks) != 1 {
			t.Fatalf("whole chunks = %v, %v", rows, err)
		}
		chunk := rows[0].Chunks[0]
		if chunk.MinTimeMs != 100 || chunk.MaxTimeMs != 300 {
			t.Fatalf("chunk bounds = [%d, %d]", chunk.MinTimeMs, chunk.MaxTimeMs)
		}
		if samples, err := r.Select(t.Context(), query); len(samples) != 0 || err != nil {
			t.Fatalf("ordinary samples = %v, %v", samples, err)
		}
		return chunk.Data
	}
	check()
	seal, err := PublishFloatSeal(t.Context(), filepath.Join(t.TempDir(), "seal"), v2part.PartID{1}, 1, 1, head, true)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("head block count = %d", count)
	}
	r.InstallFloatSeal(seal, 0)
	payload := check()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	chunk, err := chunkenc.FromData(chunkenc.EncXOR, payload)
	if err != nil || chunk.NumSamples() != 2 {
		t.Fatalf("owned chunk = %v, %v", chunk, err)
	}
}
