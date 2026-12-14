package prompart

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func TestFloatSealCheckpointIndex(t *testing.T) {
	dir := t.TempDir()
	indexes := t.TempDir()
	sealPath := filepath.Join(dir, "seal")
	id := v2part.PartID{1}
	name := string(prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "label", Value: "value"}}))
	const stale = 0x7ff0000000000002
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{"one": {
		{Name: name, Data: []points.Point{{Timestamp: 12, Value: math.Float64frombits(stale)}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	seal, err := PublishFloatSeal(t.Context(), sealPath, id, 1, 2, head, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFloatSealIndexes(t.Context(), indexes, seal); err != nil {
		t.Fatal(err)
	}
	if err := seal.Close(); err != nil {
		t.Fatal(err)
	}

	files, err := os.ReadDir(indexes)
	if err != nil || len(files) != 1 {
		t.Fatalf("index files: %v, %v", files, err)
	}
	indexPath := filepath.Join(indexes, files[0].Name())
	valid, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		data []byte
	}{
		{name: "indexed", data: valid},
		{name: "corrupt index", data: append(bytes.Clone(valid), 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := os.WriteFile(indexPath, test.data, 0600); err != nil {
				t.Fatal(err)
			}
			recovered, err := OpenCheckpointFloatSeal(t.Context(), sealPath, indexes, id, 1, 2, true)
			if err != nil {
				t.Fatal(err)
			}
			if recovered.ManifestDigest() != seal.ManifestDigest() {
				t.Fatal("seal provenance changed")
			}
			part := recovered.blocks[0].parts[0]
			if part.floatLazy == nil || part.floatLazy.opened != nil || part.data != nil {
				t.Fatal("startup opened sealed rows")
			}
			r := NewFloatReader(ReaderOptions{BlocksCacheBytes: 1 << 20})
			r.InstallFloatSeal(recovered, 0)
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			req := prom.SelectRequest{Tenant: "one", Start: 0, End: 100,
				Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
			rows, err := r.Select(t.Context(), req)
			if err != nil || len(rows) != 1 || len(rows[0].Samples) != 1 {
				t.Fatalf("select returned %v, %v", rows, err)
			}
			if sample := rows[0].Samples[0]; sample.Timestamp != 12 || math.Float64bits(sample.Value) != stale ||
				rows[0].Labels.Get("label") != "value" {
				t.Fatalf("unexpected restored row: %v", rows)
			}
		})
	}
}
