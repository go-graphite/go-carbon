package prompart

import (
	"os"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

// spec: A sealed late timestamp sequence of 64 evenly spaced samples uses fewer than 128 bytes of metadata.
func TestPerfFloatLatePayloadBytes(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	times := make([]int64, 64)
	for index := range times {
		times[index] = 1_800_000_000_000 + int64(index)*1000
	}
	ref, err := writeFloatLate(t.Context(), root, map[int]prom.LateSamples{0: prom.NewLateSamples(times)})
	if err != nil || ref.Bytes == 0 || ref.Bytes >= 128 {
		t.Fatalf("64 late timestamps: %d bytes, error %v", ref.Bytes, err)
	}
}

type perfProbeIndex struct {
	partQueryIndex
	reads int
	key   labels.Labels
}

func (index *perfProbeIndex) labelsAt(_ int, _ *labels.ScratchBuilder) labels.Labels {
	index.reads++
	return index.key
}

// spec: Probing 4 timestamps in one series seeks its row once, with 2 label accesses for a one-row source.
func TestPerfFloatBatchProbe(t *testing.T) {
	data := []points.Point{{Timestamp: 1, Value: 1}, {Timestamp: 2, Value: 2}, {Timestamp: 4, Value: 4}}
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{"one": {{Name: name, Data: data}}})
	if err != nil {
		t.Fatal(err)
	}
	index := &perfProbeIndex{key: head.blocks[0].part.keys[0]}
	head.blocks[0].part.index = index
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	reader.AppendFloatHead(head)
	var scratch FloatProbeScratch
	hits, err := reader.ProbeFloatSamples(t.Context(), "one", name, []int64{1, 2, 3, 4}, false, &scratch)
	if err != nil || len(hits) != 4 || !hits[0].Present || !hits[1].Present || hits[2].Present || hits[3].Value != 4 || index.reads != 2 {
		t.Fatalf("probe returned %+v with %d label accesses: %v", hits, index.reads, err)
	}
}
