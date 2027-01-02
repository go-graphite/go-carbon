package prompart

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

// spec: Opening 1 checkpointed Prometheus float seal reads no sealed rows into memory before the first query.
func TestPerfFloatSealCheckpointIndex(t *testing.T) {
	dir := t.TempDir()
	indexes := t.TempDir()
	sealPath := filepath.Join(dir, "seal")
	id := v2part.PartID{1}
	labelValue := strings.Repeat("value", 64)
	name := string(prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "label", Value: labelValue}}))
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
	if err := WriteFloatSealIndexes(t.Context(), indexes, seal, false); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := seal.Close(); err != nil {
			t.Error(err)
		}
	})

	files, err := os.ReadDir(indexes)
	if err != nil || len(files) != 1 {
		t.Fatalf("index files: %v, %v", files, err)
	}
	indexPath := filepath.Join(indexes, files[0].Name())
	valid, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFloatSealIndexes(t.Context(), indexes, seal, true); err != nil {
		t.Fatal(err)
	}
	written, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(written) >= len(valid) || !bytes.HasPrefix(written, []byte(floatIndexCompressedMagic)) {
		t.Fatal("checkpoint writer did not compress a compressible index")
	}
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	packed := encoder.EncodeAll(valid, []byte(floatIndexCompressedMagic))
	for _, test := range []struct {
		name             string
		data             []byte
		compressed       bool
		removeBeforeOpen bool
	}{
		{name: "indexed", data: valid},
		{name: "compressed index from writer", data: written, compressed: true},
		{name: "legacy compressed index", data: packed, compressed: true},
		{name: "truncated compressed index", data: packed[:len(packed)-1]},
		{name: "missing index", removeBeforeOpen: true},
		{name: "removed index"},
		{name: "corrupt index", data: append(bytes.Clone(valid), 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := test.data
			if data == nil {
				data = valid
			}
			if err := os.WriteFile(indexPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			open := OpenCheckpointFloatSeal
			if test.removeBeforeOpen {
				if err := os.Remove(indexPath); err != nil {
					t.Fatal(err)
				}
				if _, err := open(t.Context(), sealPath, indexes, id, 1, 2, true); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected the required index to be missing, got %v", err)
				}
				open = OpenCompactCheckpointFloatSeal
			}
			recovered, err := open(t.Context(), sealPath, indexes, id, 1, 2, true)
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
			if test.data == nil && !test.removeBeforeOpen {
				if err := os.Remove(indexPath); err != nil {
					t.Fatal(err)
				}
			}
			if test.compressed {
				part := recovered.blocks[0].parts[0]
				if _, _, err := readFloatIndexCheckpoint(indexPath, part.desc, part.floatLazy.digest); err != nil {
					t.Fatalf("read compressed index: %v", err)
				}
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
				rows[0].Labels.Get("label") != labelValue {
				t.Fatalf("unexpected restored row: %v", rows)
			}
		})
	}
}
