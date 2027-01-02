package prompart

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func legacyLateRows(rows map[int]prom.LateSamples) map[int][]int64 {
	late := make(map[int][]int64, len(rows))
	for row, samples := range rows {
		late[row] = slices.Collect(samples.Timestamps())
	}
	return late
}

// spec: A Prometheus float seal stores the late timestamp fixture in fewer bytes than the legacy encoding and preserves the exact arrival sequence.
func TestPerfFloatLateRoundTrip(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	want := map[int][]int64{
		0: {0, 0, -67, 315},
		2: {1, 2, 3, 4},
		3: {1},
		9: {math.MaxInt64, math.MinInt64, math.MaxInt64},
	}
	rng := rand.New(rand.NewPCG(42, 17))
	for row := 10; row < 100; row += 2 {
		var timestamp int64
		for range 1 + rng.IntN(64) {
			timestamp += int64(rng.IntN(9)-4) * 15000
			want[row] = append(want[row], timestamp)
		}
	}
	// A wide row crosses compressed frames and the row reader's buffer.
	for range 5000 {
		want[99] = append(want[99], int64(rng.Uint64()))
	}
	late := make(map[int]prom.LateSamples, len(want))
	for row, times := range want {
		mid := len(times) / 2
		merged := prom.NewLateSamples(times[:mid])
		merged.Extend(prom.NewLateSamples(times[mid:]))
		late[row] = merged
	}
	ref, err := writeFloatLate(t.Context(), root, late)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := os.ReadFile(filepath.Join(root.Name(), ref.Name))
	if err != nil || len(stored) == 0 {
		t.Fatalf("read late timestamp object: %v", err)
	}
	v1 := []byte(floatLateMagicV1)
	prior := -1
	for _, row := range slices.Sorted(maps.Keys(want)) {
		times := want[row]
		v1 = binary.AppendUvarint(v1, uint64(row-prior))
		v1 = binary.AppendUvarint(v1, uint64(len(times)))
		var last int64
		for _, t := range times {
			v1 = binary.AppendVarint(v1, t-last)
			last = t
		}
		prior = row
	}
	old := testFloatLateBlob(t, root, v1)
	if ref.Bytes >= old.Bytes {
		t.Fatalf("late timestamps use %d bytes versus %d legacy bytes", ref.Bytes, old.Bytes)
	}
	for _, version := range []blob{old, ref} {
		got, err := readFloatLate(t.Context(), root, 100, version)
		if err != nil || !maps.EqualFunc(legacyLateRows(got), want, slices.Equal[[]int64]) {
			t.Fatalf("read late timestamps from %s: %v; rows %d, want %d", version.Name, err, len(got), len(want))
		}
		stream, err := openArchiveLateRows(t.Context(), root, 100, version)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.close()
		for ordinal := range 100 {
			samples, err := stream.at(ordinal)
			if err != nil || !slices.Equal(slices.Collect(samples.Timestamps()), want[ordinal]) {
				t.Fatalf("stream late ordinal %d: %v", ordinal, err)
			}
		}
		if stream.next != 0 {
			t.Fatal("late stream did not reach its verified end")
		}
		if _, err := readFloatLate(t.Context(), root, 99, version); !errors.Is(err, errFloatLate) {
			t.Fatalf("out-of-range row: %v", err)
		}
	}
	for _, raw := range [][]byte{v1[:len(v1)-1], stored[:len(stored)-1], []byte(floatLateMagic + "junk")} {
		if _, err := readFloatLate(t.Context(), root, 100, testFloatLateBlob(t, root, raw)); !errors.Is(err, errFloatLate) {
			t.Fatalf("malformed late object: %v", err)
		}
	}
}

func testFloatLateBlob(t *testing.T, root *os.Root, raw []byte) blob {
	t.Helper()
	digest := sha256.Sum256(raw)
	ref := blob{Name: floatLateName(digest), Bytes: uint64(len(raw)), SHA256: digest}
	if err := os.WriteFile(filepath.Join(root.Name(), ref.Name), raw, 0600); err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestFloatLateObjectRequired(t *testing.T) {
	const tenant = "tenant"
	ctx, id := t.Context(), v2part.PartID{1}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		tenant: {{
			Name: string(prom.AppendValidatedName(nil, tenant, "metric", nil)),
			Data: []points.Point{{Timestamp: 10, Value: 1}, {Timestamp: 20, Value: 2}},
			Late: prom.NewLateSamples([]int64{10}),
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
				!slices.Equal(slices.Collect(recovered.blocks[0].parts[0].late[0].Timestamps()), []int64{10}) {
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
	t.Parallel()
	const tenant = "tenant"
	const seriesCount, samplesPerSeries = 16384, 54
	// Long timestamps reach the legacy JSON cap with fewer sample encodes.
	const timestampStart = 1_793_400_000_000_000_000
	stamps := make([]int64, samplesPerSeries)
	data := make([]points.Point, len(stamps))
	for i := range stamps {
		stamps[i] = timestampStart + int64(i)*1000
		data[i] = points.Point{Timestamp: stamps[i], Value: float64(i)}
	}
	late := prom.NewLateSamples(stamps)
	batch := make([]prom.WriteSeries, seriesCount)
	for i := range batch {
		name := prom.AppendValidatedName(nil, tenant, "metric", []prom.Label{{Name: "id", Value: strconv.Itoa(i)}})
		batch[i] = prom.WriteSeries{Name: string(name), Data: data, Late: late}
	}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: batch})
	if err != nil {
		t.Fatal(err)
	}
	rows := head.blocks[0].part.late
	if len(rows) != seriesCount {
		t.Fatalf("late rows: got %d, want %d", len(rows), seriesCount)
	}
	// Each legacy row encodes the same array of timestamps, before map overhead.
	encodedRow, err := json.Marshal(stamps)
	if minimumBytes := len(encodedRow) * len(rows); err != nil || minimumBytes <= maxInventoryBytes {
		t.Fatalf("legacy manifest fixture does not exceed the inventory cap: at least %d bytes, %v", minimumBytes, err)
	}
	dir := filepath.Join(t.TempDir(), "dense")
	seal, err := PublishFloatSeal(t.Context(), dir, v2part.PartID{1}, 1, 1, head, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := seal.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, floatManifest))
	if err != nil || len(raw) > maxInventoryBytes {
		t.Fatalf("read new manifest: %d bytes, %v", len(raw), err)
	}
}
