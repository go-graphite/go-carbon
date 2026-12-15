package prompart

import (
	"encoding/json"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func TestFloatLateRoundTrip(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	want := map[int][]int64{0: {0, 0, -67, 315}, 9: {math.MaxInt64, math.MinInt64, math.MaxInt64}}
	ref, err := writeFloatLate(t.Context(), root, want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readFloatLate(t.Context(), root, 10, ref)
	if err != nil || !maps.EqualFunc(got, want, slices.Equal[[]int64]) {
		t.Fatalf("read late timestamps: %v, %v, want %v", got, err, want)
	}
	if _, err := readFloatLate(t.Context(), root, 9, ref); !errors.Is(err, errFloatLate) {
		t.Fatalf("out-of-range row: %v", err)
	}
}

func TestFloatLateObjectRequired(t *testing.T) {
	const tenant = "tenant"
	ctx, id := t.Context(), v2part.PartID{1}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		tenant: {{
			Name: string(prom.AppendValidatedName(nil, tenant, "metric", nil)),
			Data: []points.Point{{Timestamp: 10, Value: 1}, {Timestamp: 20, Value: 2}},
			Late: []int64{10},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir, indexes := filepath.Join(t.TempDir(), "seal"), t.TempDir()
	seal, err := PublishFloatSeal(ctx, dir, id, 1, 1, head, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(WriteFloatSealIndexes(ctx, indexes, seal, false), seal.Close()); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	m, digest, err := readFloatSealManifest(root, id, 1, 1, floatIntakeStream)
	if err != nil || digest != seal.ManifestDigest() || m.Late != nil || len(m.LateObjects) != 1 {
		t.Fatalf("read seal with late object: %v, %v", m, err)
	}
	name := m.Parts[0]
	path := filepath.Join(dir, name, m.LateObjects[name].Name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	checkOpen := func(want error) {
		t.Helper()
		for _, indexDir := range []string{"", indexes} {
			recovered, err := openFloatSeal(ctx, dir, indexDir, id, 1, 1, true, floatIntakeStream)
			if want != nil {
				if !errors.Is(err, want) {
					t.Errorf("open with indexes %q: %v, want %v", indexDir, err, want)
				}
			} else if err != nil || recovered.ManifestDigest() != digest ||
				!slices.Equal(recovered.blocks[0].parts[0].late[0], []int64{10}) {
				t.Errorf("late seal round trip with indexes %q: %v", indexDir, err)
			}
			if err := recovered.Close(); err != nil {
				t.Error(err)
			}
		}
	}
	checkOpen(nil)
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	checkOpen(errFloatLate)
	if err := os.WriteFile(path, raw[:len(raw)-1], 0600); err != nil {
		t.Fatal(err)
	}
	checkOpen(errFloatLate)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	checkOpen(os.ErrNotExist)
}

func TestPublishFloatSealDenseLate(t *testing.T) {
	const tenant = "tenant"
	const seriesCount, samplesPerSeries = 16384, 76
	stamps := make([]int64, samplesPerSeries)
	data := make([]points.Point, len(stamps))
	for i := range stamps {
		stamps[i] = 1793400000000 + int64(i)*1000
		data[i] = points.Point{Timestamp: stamps[i], Value: float64(i)}
	}
	batch := make([]prom.WriteSeries, seriesCount)
	for i := range batch {
		name := prom.AppendValidatedName(nil, tenant, "metric", []prom.Label{{Name: "id", Value: strconv.Itoa(i)}})
		batch[i] = prom.WriteSeries{Name: string(name), Data: data, Late: stamps}
	}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: batch})
	if err != nil {
		t.Fatal(err)
	}
	legacy := floatSealManifest{Late: map[string]map[int][]int64{tenant: head.blocks[0].part.late}}
	raw, err := json.Marshal(legacy)
	if err != nil || len(raw) <= maxInventoryBytes {
		t.Fatalf("legacy manifest fixture does not exceed the inventory cap: %d bytes, %v", len(raw), err)
	}
	dir := filepath.Join(t.TempDir(), "dense")
	seal, err := PublishFloatSeal(t.Context(), dir, v2part.PartID{1}, 1, 1, head, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := seal.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(filepath.Join(dir, floatManifest))
	if err != nil || len(raw) > maxInventoryBytes {
		t.Fatalf("read new manifest: %d bytes, %v", len(raw), err)
	}
}
