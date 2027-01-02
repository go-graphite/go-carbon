package prompart

import (
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

// spec: Sealing a published scalar head reuses 1 immutable row payload without rebuilding it from the journal batch.
func TestPerfPublishedFloatSealHeadReuse(t *testing.T) {
	series := prom.WriteSeries{Name: string(prom.AppendValidatedName(nil, "one", "metric", nil)), Data: []points.Point{{Timestamp: 1, Value: 2}}}
	batches := map[string][]prom.WriteSeries{"one": {series}}
	published, _, err := PrepareFloatHead(batches)
	if err != nil {
		t.Fatal(err)
	}
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = reader.Close() })
	reader.AppendFloatHead(published)
	series.Data = []points.Point{{Timestamp: 1, Value: 2}}
	batches["one"][0] = series
	seal, err := reader.PrepareFloatSealHead(1, batches, false)
	if err != nil {
		t.Fatal(err)
	}
	if &seal.blocks[0].part.live[0][0] != &published.blocks[0].part.live[0][0] {
		t.Fatal("sealing rebuilt the published row")
	}
}
