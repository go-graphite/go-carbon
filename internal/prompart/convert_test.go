package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func floatChunk(t *testing.T, c chunkenc.Chunk, points ...pointBits) chunks.Meta {
	t.Helper()
	app, err := c.Appender()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range points {
		app.Append(0, p.Timestamp, math.Float64frombits(p.Bits))
	}
	return chunks.Meta{Chunk: c, MinTime: points[0].Timestamp, MaxTime: points[len(points)-1].Timestamp}
}

func importFixture(t *testing.T) string {
	t.Helper()
	dir := writeSourceBlock(t, blockBounds{-10, 11}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: ""}},
			chunks: []chunks.Meta{
				floatChunk(t, chunkenc.NewXORChunk(),
					pointBits{-10, 1 << 63}, pointBits{-9, 0}, pointBits{0, 0x7ff800000000003a}, pointBits{1, 0}),
				floatChunk(t, chunkenc.NewXORChunk(),
					pointBits{2, 0}, pointBits{3, value.StaleNaN}, pointBits{7, 0}, pointBits{10, 0}),
			},
		},
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "beta"}},
			times:  [][]int64{{1, 2}},
		},
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "gamma"}},
			chunks: []chunks.Meta{
				floatChunk(t, chunkenc.NewXOR2Chunk(), pointBits{4, math.Float64bits(1.25)}, pointBits{5, math.Float64bits(math.Inf(1))}),
			},
		},
	}, nil)
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer ir.Close()
	ps, err := ir.Postings(t.Context(), prom.NameLabel, "alpha", "beta")
	if err != nil {
		t.Fatal(err)
	}
	stones := tombstones.NewMemTombstones()
	for _, ivs := range [][]tombstones.Interval{
		{{Mint: -9, Maxt: -9}, {Mint: 1, Maxt: 2}, {Mint: 7, Maxt: 7}},
		{{Mint: 1, Maxt: 2}},
	} {
		if !ps.Next() {
			t.Fatalf("read fixture postings: %v", ps.Err())
		}
		stones.AddInterval(ps.At(), ivs...)
	}
	if _, err := tombstones.WriteFile(slog.Default(), dir, stones); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestImportBlock(t *testing.T) {
	dir := importFixture(t)
	t.Run("readback", func(t *testing.T) { testImportBlockReadback(t, dir) })
	t.Run("publication failures", func(t *testing.T) { testImportBlockPublishFailures(t, dir) })
}

func testImportBlockReadback(t *testing.T, dir string) {
	t.Helper()
	source := blockFiles(t, dir)
	parent := t.TempDir()
	first, second := filepath.Join(parent, "part-a"), filepath.Join(parent, "part-b")
	report, err := ImportBlock(t.Context(), dir, testTenant, first)
	if err != nil {
		t.Fatal(err)
	}
	if report.Block != testBlockID || report.Tenant != testTenant || report.MinTime != -10 || report.MaxTime != 10 ||
		report.Series != 2 || report.Samples != 6 || report.Stale != 1 ||
		report.VerifiedSeries != 2 || report.VerifiedSamples != 6 || report.VerifiedStale != 1 {
		t.Fatalf("unexpected import report %+v", report)
	}
	repeated, err := ImportBlock(t.Context(), dir, testTenant, second)
	if err != nil {
		t.Fatal(err)
	}
	if report != repeated {
		t.Fatalf("reports differ: %+v versus %+v", report, repeated)
	}
	var bytesOnDisk uint64
	for _, name := range []string{descriptorName, dataName, indexName} {
		a := mustRead(t, filepath.Join(first, name))
		b := mustRead(t, filepath.Join(second, name))
		if !bytes.Equal(a, b) {
			t.Fatalf("noncanonical %s", name)
		}
		bytesOnDisk += uint64(len(a))
	}
	if report.PartBytes != bytesOnDisk {
		t.Fatalf("report part bytes %d, on disk %d", report.PartBytes, bytesOnDisk)
	}
	if !maps.Equal(source, blockFiles(t, dir)) {
		t.Fatal("import changed the source block")
	}

	digest := sha256.Sum256(mustRead(t, filepath.Join(first, descriptorName)))
	if report.Descriptor != hex.EncodeToString(digest[:]) {
		t.Fatal("report descriptor digest differs from bytes on disk")
	}
	root, err := os.OpenRoot(first)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	p, err := openPart(root, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	wantSource := v2part.Provenance{Incarnation: v2part.PartID(testBlockID), Stream: "tsdb-block", MinOrder: 1, MaxOrder: 1, Seq: 1}
	if p.desc.Group != "prometheus" || p.desc.Source != wantSource ||
		p.desc.SourceBounds != (sourceBounds{MinTime: -10, MaxTime: 11}) ||
		report.Part != hex.EncodeToString(p.desc.Part[:]) {
		t.Fatalf("unexpected descriptor identity or provenance: %+v", p.desc)
	}

	// Replacing a pathname after open must not change this reader's input.
	partData := filepath.Join(first, dataName)
	replaced := filepath.Join(parent, "old-data")
	if err := os.Rename(partData, replaced); err != nil {
		t.Fatal(err)
	}
	damaged := mustRead(t, replaced)
	damaged[len(damaged)-1] ^= 0x01
	if err := os.WriteFile(partData, damaged, 0600); err != nil {
		t.Fatal(err)
	}

	oracle := readTSDBOracle(t, dir)
	if !reflect.DeepEqual(oracle[0].points, []pointBits{{-10, 1 << 63}, {0, 0x7ff800000000003a}, {3, value.StaleNaN}, {10, 0}}) {
		t.Fatalf("fixture did not preserve the intended TSDB bits: %+v", oracle[0].points)
	}
	checkOracle(t, p, oracle)
	if _, err := ImportBlock(t.Context(), dir, testTenant, first); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("reimport to occupied directory: %v", err)
	}

	p, err = openPart(root, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	for range report.Samples {
		if _, err := p.point(); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.data.finish(); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("expected data digest failure on new open, got %v", err)
	}
}

type oracleSeries struct {
	labels []prom.Label
	points []pointBits
}

// Enumerate the TSDB readers directly. This oracle uses a membership test
// over all tombstone intervals independently of the importer's merge walk.
func readTSDBOracle(t *testing.T, dir string) []oracleSeries {
	t.Helper()
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(dir, "chunks"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	stones, _, err := tombstones.ReadTombstones(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer stones.Close()
	name, all := index.AllPostingsKey()
	ps, err := ir.Postings(t.Context(), name, all)
	if err != nil {
		t.Fatal(err)
	}
	builder := labels.NewScratchBuilder(8)
	var result []oracleSeries
	for ps.Next() {
		ref := ps.At()
		var metas []chunks.Meta
		if err := ir.Series(ref, &builder, &metas); err != nil {
			t.Fatal(err)
		}
		deleted, err := stones.Get(ref)
		if err != nil {
			t.Fatal(err)
		}
		var s oracleSeries
		builder.Labels().Range(func(l labels.Label) { s.labels = append(s.labels, prom.Label{Name: l.Name, Value: l.Value}) })
		for _, m := range metas {
			chunk, iterable, err := cr.ChunkOrIterable(m)
			if err != nil || iterable != nil {
				t.Fatalf("read fixture chunk: %v (%v)", err, iterable)
			}
			it := chunk.Iterator(nil)
			for typ := it.Next(); typ == chunkenc.ValFloat; typ = it.Next() {
				ts, v := it.At()
				if !slices.ContainsFunc(deleted, func(iv tombstones.Interval) bool { return iv.InBounds(ts) }) {
					s.points = append(s.points, pointBits{ts, math.Float64bits(v)})
				}
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
		}
		if len(s.points) > 0 {
			result = append(result, s)
		}
	}
	if err := ps.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func checkOracle(t *testing.T, p *partReader, oracle []oracleSeries) {
	t.Helper()
	for _, s := range oracle {
		run, err := p.next(s.labels)
		if err != nil || run.Bytes != uint64(len(s.points))*sampleBytes ||
			run.MinMS != s.points[0].Timestamp || run.MaxMS != s.points[len(s.points)-1].Timestamp {
			t.Fatalf("run metadata %+v, error %v, want %+v", run, err, s)
		}
		for _, want := range s.points {
			got, err := p.point()
			if err != nil || got != want {
				t.Fatalf("point %+v, error %v, want %+v", got, err, want)
			}
		}
	}
	if err := p.finish(); err != nil {
		t.Fatal(err)
	}
}

func TestImportBlockSourceErrors(t *testing.T) {
	parent := t.TempDir()
	for _, tc := range []struct {
		name, diagnostic string
		chunk            func() chunks.Meta
		corrupt          bool
	}{
		{
			name: "corrupt chunk checksum", diagnostic: "checksum", corrupt: true,
			chunk: func() chunks.Meta {
				return floatChunk(t, chunkenc.NewXORChunk(), pointBits{10, 0})
			},
		},
		{
			name: "out of window sample", diagnostic: "outside indexed chunk bounds",
			chunk: func() chunks.Meta {
				m := floatChunk(t, chunkenc.NewXORChunk(), pointBits{10, 0}, pointBits{11, 0})
				m.MaxTime = 10
				return m
			},
		},
		{
			name: "native histogram", diagnostic: "unsupported TSDB chunk encoding",
			chunk: func() chunks.Meta {
				h := chunkenc.NewHistogramChunk()
				app, err := h.Appender()
				if err != nil {
					t.Fatal(err)
				}
				if _, _, _, err := app.AppendHistogram(nil, 0, 10, &histogram.Histogram{Count: 1, ZeroCount: 1}, true); err != nil {
					t.Fatal(err)
				}
				return chunks.Meta{Chunk: h, MinTime: 10, MaxTime: 10}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := writeSourceBlock(t, blockBounds{0, 11}, []testSeries{
				{labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}}, times: [][]int64{{0}}},
				{labels: []prom.Label{{Name: prom.NameLabel, Value: "beta"}}, chunks: []chunks.Meta{tc.chunk()}},
			}, nil)
			if tc.corrupt {
				path := filepath.Join(dir, "chunks", "000001")
				data := mustRead(t, path)
				data[len(data)-1] ^= 0x1
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ImportBlock(t.Context(), dir, testTenant, filepath.Join(parent, "part")); err == nil ||
				!strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("import error = %v, want %q", err, tc.diagnostic)
			}
			requireEmptyDir(t, parent)
		})
	}
}

func testImportBlockPublishFailures(t *testing.T, dir string) {
	t.Helper()
	parent := t.TempDir()
	dest := filepath.Join(parent, "part")
	originalSync := filesync.Sync
	t.Cleanup(func() { filesync.Sync = originalSync })
	injected := errors.New("injected durability failure")
	for _, object := range []string{dataName, indexName, descriptorName, "stage directory"} {
		t.Run(object, func(t *testing.T) {
			filesync.Sync = func(path string, f interface{ Sync() error }) error {
				basename := filepath.Base(filepath.Clean(path))
				if basename != object && !(object == "stage directory" && strings.HasPrefix(basename, stagingPrefix)) {
					return originalSync(path, f)
				}
				if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("visible part before rename: %v", err)
				}
				return injected
			}
			_, err := ImportBlock(t.Context(), dir, testTenant, dest)
			if !errors.Is(err, injected) {
				t.Fatalf("import error = %v, want injected failure", err)
			}
			requireEmptyDir(t, parent)
		})
	}
	t.Run("cancel before rename", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		filesync.Sync = func(path string, f interface{ Sync() error }) error {
			if strings.HasPrefix(filepath.Base(filepath.Clean(path)), stagingPrefix) {
				cancel()
			}
			return originalSync(path, f)
		}
		if _, err := ImportBlock(ctx, dir, testTenant, dest); !errors.Is(err, context.Canceled) {
			t.Fatalf("import error = %v, want cancellation", err)
		}
		requireEmptyDir(t, parent)
	})
	t.Run("corrupt before readback", func(t *testing.T) {
		filesync.Sync = func(path string, f interface{ Sync() error }) error {
			if filepath.Base(filepath.Clean(path)) == descriptorName {
				p := filepath.Join(filepath.Dir(path), dataName)
				data := mustRead(t, p)
				data[len(data)-1] ^= 0x1
				if err := os.WriteFile(p, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			return originalSync(path, f)
		}
		_, err := ImportBlock(t.Context(), dir, testTenant, dest)
		if err == nil || !strings.Contains(err.Error(), "readback sample bits differ") {
			t.Fatalf("import error = %v, want bit mismatch", err)
		}
		requireEmptyDir(t, parent)
	})
	t.Run("publication collision", func(t *testing.T) {
		filesync.Sync = func(path string, f interface{ Sync() error }) error {
			if strings.HasPrefix(filepath.Base(filepath.Clean(path)), stagingPrefix) {
				if err := os.Mkdir(dest, 0700); err != nil {
					t.Fatal(err)
				}
			}
			return originalSync(path, f)
		}
		_, err := ImportBlock(t.Context(), dir, testTenant, dest)
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("import error = %v, want destination collision", err)
		}
		requireEmptyDir(t, dest)
		if err := os.Remove(dest); err != nil {
			t.Fatal(err)
		}
		requireEmptyDir(t, parent)
	})
	t.Run("parent sync after rename", func(t *testing.T) {
		filesync.Sync = func(path string, f interface{ Sync() error }) error {
			if filepath.Clean(path) == parent {
				return injected
			}
			return originalSync(path, f)
		}
		_, err := ImportBlock(t.Context(), dir, testTenant, dest)
		if !errors.Is(err, injected) || !strings.Contains(err.Error(), "verified part installed") {
			t.Fatalf("import error = %v, want post-rename sync failure", err)
		}
		if len(blockFiles(t, dest)) != 3 {
			t.Fatal("published part missing inventory after parent sync failure")
		}
	})
}

func TestReadPartDescriptorRejectsPathsAndPinMismatch(t *testing.T) {
	dir := writeSourceBlock(t, blockBounds{10, 11}, nil, nil)
	part := filepath.Join(t.TempDir(), "part")
	if _, err := ImportBlock(t.Context(), dir, testTenant, part); err != nil {
		t.Fatal(err)
	}
	b := mustRead(t, filepath.Join(part, descriptorName))
	pin := sha256.Sum256(b)
	d, err := readPartDescriptor(bytes.NewReader(b), pin)
	if err != nil {
		t.Fatal(err)
	}
	pin[0] ^= 1
	if _, err := readPartDescriptor(bytes.NewReader(b), pin); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("descriptor pin error = %v", err)
	}
	for _, name := range []string{"../data.part", "/data.part", "./data.part", "nested/data.part", ""} {
		d.Files[0].Name = name
		invalid, err := d.seal()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := readPartDescriptor(bytes.NewReader(invalid), sha256.Sum256(invalid)); err == nil ||
			!strings.Contains(err.Error(), "invalid sealed data.part reference") {
			t.Errorf("descriptor accepted path %q, error = %v", name, err)
		}
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected empty directory, entries=%v, error=%v", entries, err)
	}
}
