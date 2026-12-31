package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

var testBlockID = ulid.ULID{15: 1}

const testTenant = "example.team"

type testSeries struct {
	labels []prom.Label
	times  [][]int64
	chunks []chunks.Meta
}

func writeSourceBlock(t *testing.T, bounds blockBounds, series []testSeries, badRef *chunks.ChunkRef) string {
	t.Helper()
	return writeSourceBlockID(t, testBlockID, bounds, series, badRef)
}

func writeSourceBlockID(t *testing.T, id ulid.ULID, bounds blockBounds, series []testSeries, badRef *chunks.ChunkRef) string {
	t.Helper()
	return writeSourceBlockIn(t, t.TempDir(), id, bounds, series, badRef)
}

func writeSourceBlockIn(t *testing.T, root string, id ulid.ULID, bounds blockBounds, series []testSeries, badRef *chunks.ChunkRef, shared ...chunks.Meta) string {
	t.Helper()
	dir := filepath.Join(root, id.String())
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeTestMeta(t, dir, map[string]any{
		"ulid": id, "version": 1, "minTime": bounds.min, "maxTime": bounds.max,
	})

	// Small segments exercise cross-segment reads in the ordinary fixtures.
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"), chunks.WithSegmentSize(4096))
	if err != nil {
		t.Fatal(err)
	}
	writer, err := index.NewWriter(t.Context(), filepath.Join(dir, "index"))
	if err != nil {
		cw.Close()
		t.Fatal(err)
	}
	defer func() {
		if err := errors.Join(writer.Close(), cw.Close()); err != nil {
			t.Fatalf("close fixture writers: %v", err)
		}
	}()

	symbols := make(map[string]bool)
	for _, s := range series {
		for _, l := range s.labels {
			symbols[l.Name] = true
			symbols[l.Value] = true
		}
	}
	for _, sym := range slices.Sorted(maps.Keys(symbols)) {
		if err := writer.AddSymbol(sym); err != nil {
			t.Fatal(err)
		}
	}

	if len(shared) != 0 {
		// Large index fixtures can reference a single encoded sample.
		if err := cw.WriteChunks(shared...); err != nil {
			t.Fatal(err)
		}
	}
	builder := labels.NewScratchBuilder(8)
	for i, s := range series {
		metas := slices.Clone(s.chunks)
		for _, ts := range s.times {
			c := chunkenc.NewXORChunk()
			app, err := c.Appender()
			if err != nil {
				t.Fatal(err)
			}
			for j, stamp := range ts {
				app.Append(0, stamp, float64(j))
			}
			metas = append(metas, chunks.Meta{Chunk: c, MinTime: ts[0], MaxTime: ts[len(ts)-1]})
		}
		if err := cw.WriteChunks(metas...); err != nil {
			t.Fatal(err)
		}
		if badRef != nil {
			metas[len(metas)-1].Ref = *badRef
		}
		builder.Reset()
		for _, l := range s.labels {
			// Preserve malformed label order and duplicates in the fixture.
			builder.Add(l.Name, l.Value)
		}
		if len(shared) != 0 {
			if len(metas) != 0 {
				t.Fatal("fixture cannot mix shared and per-series chunks")
			}
			metas = shared
		}
		if err := writer.AddSeries(storage.SeriesRef(i), builder.Labels(), metas...); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func writeTestMeta(t *testing.T, dir string, fields map[string]any) {
	t.Helper()
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func blockFiles(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	snapshot := make(map[string][32]byte)
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			snapshot[path] = sha256.Sum256(data)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestVerifySourceBlock(t *testing.T) {
	bounds := blockBounds{min: 0, max: 101}
	input := []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "_"}},
			times:  [][]int64{{0, 3}, {70, 100}},
		},
		{
			labels: []prom.Label{
				{Name: prom.NameLabel, Value: "requests.total"},
				{Name: "empty", Value: ""},
				{Name: "instance", Value: "edge.eu#1"},
				{Name: "zone", Value: "北"},
			},
			times: [][]int64{{30}},
		},
	}
	dir := writeSourceBlock(t, bounds, input, nil)
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ir.Close() })
	oracle, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { oracle.Close() })
	name, value := index.AllPostingsKey()
	postings, err := oracle.Postings(t.Context(), name, value)
	if err != nil {
		t.Fatal(err)
	}
	builder := labels.NewScratchBuilder(32)
	var metas []chunks.Meta
	wantIDs := []string{
		"example%2Eteam.%5F._",
		"example%2Eteam.requests%2Etotal.instance:edge%2Eeu%231#zone:%E5%8C%97",
	}
	rows := 0
	var firstRef storage.SeriesRef
	err = scanSourceIndex(t.Context(), ir, testTenant, bounds, func(got sourceSeries) error {
		if !postings.Next() || got.ref != postings.At() {
			t.Fatalf("series %d: unexpected reference %d", rows, got.ref)
		}
		if err := oracle.Series(postings.At(), &builder, &metas); err != nil {
			t.Fatal(err)
		}
		var want []prom.Label
		builder.Labels().Range(func(l labels.Label) { want = append(want, prom.Label{Name: l.Name, Value: l.Value}) })
		if !slices.Equal(got.labels, want) || !slices.Equal(want, input[rows].labels) {
			t.Fatalf("series %d labels = %v, want %v", rows, got.labels, want)
		}
		if !slices.Equal(got.chunks, metas) || len(metas) != len(input[rows].times) {
			t.Fatalf("series %d chunks = %v, want %v", rows, got.chunks, metas)
		}
		if string(got.id) != wantIDs[rows] {
			t.Fatalf("series %d id = %q, want %q", rows, got.id, wantIDs[rows])
		}
		if rows == 0 {
			firstRef = got.ref
		}
		rows++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows != len(input) || postings.Next() || postings.Err() != nil {
		t.Fatalf("scanned %d series, want %d, oracle error %v", rows, len(input), postings.Err())
	}

	stones := tombstones.NewMemTombstones()
	stones.AddInterval(firstRef, tombstones.Interval{Mint: 0, Maxt: 3})
	if _, err := tombstones.WriteFile(slog.Default(), dir, stones); err != nil {
		t.Fatal(err)
	}
	before := blockFiles(t, dir)
	report, err := VerifySourceBlock(t.Context(), dir+string(os.PathSeparator), testTenant)
	if err != nil {
		t.Fatal(err)
	}
	want := SourceReport{Tenant: testTenant, Block: testBlockID, MinTime: 0, MaxTime: 101, Series: 2, Chunks: 3}
	if report != want {
		t.Fatalf("report = %+v, want %+v", report, want)
	}
	if after := blockFiles(t, dir); !maps.Equal(before, after) {
		t.Fatal("verification changed the source block")
	}

	t.Run("relative block directory", func(t *testing.T) {
		t.Chdir(dir)
		report, err := VerifySourceBlock(t.Context(), ".", testTenant)
		if err != nil || report != want {
			t.Fatalf("report = %+v, error = %v, want %+v", report, err, want)
		}
	})

	segment := filepath.Join(dir, "chunks", "000001")
	data, err := os.ReadFile(segment)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(segment, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySourceBlock(t.Context(), dir, testTenant); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt chunk checksum error = %v", err)
	}

	path := filepath.Join(dir, tombstones.TombstonesFilename)
	if err := os.WriteFile(path, []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySourceBlock(t.Context(), dir, testTenant); err == nil || !strings.Contains(err.Error(), "read tombstones") {
		t.Fatalf("corrupt tombstones error = %v", err)
	}
}

func TestVerifyMalformedSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		labels []prom.Label
		times  []int64
		badRef *chunks.ChunkRef
		pad    bool
		want   string
	}{
		{
			name: "unsorted labels", labels: []prom.Label{{Name: "z", Value: "1"}, {Name: "a", Value: "2"}},
			want: "label names out of order",
		},
		{
			name: "duplicate labels", labels: []prom.Label{{Name: "a", Value: "1"}, {Name: "a", Value: "2"}},
			pad: true, want: "duplicate label name",
		},
		{
			name: "empty label name", labels: []prom.Label{{Name: "", Value: "1"}},
			want: "empty label name",
		},
		{
			name: "invalid UTF-8 name", labels: []prom.Label{{Name: "a\xff", Value: "1"}},
			want: "invalid UTF-8 in label name",
		},
		{
			name: "invalid UTF-8 value", labels: []prom.Label{{Name: "a", Value: "\xff"}},
			want: "invalid UTF-8 in label value",
		},
		{
			name: "identity too long", labels: []prom.Label{{Name: "a", Value: strings.Repeat(".", 350_000)}},
			want: "canonical identity exceeds",
		},
		{
			name: "missing chunk segment", badRef: new(chunks.ChunkRef(chunks.NewBlockChunkRef(1, 8))),
			want: "segment index 1 out of range",
		},
		{
			name: "chunk offset past end", badRef: new(chunks.ChunkRef(chunks.NewBlockChunkRef(0, 4096))),
			want: "segment doesn't include enough bytes",
		},
		{
			name: "chunk before lower bound", times: []int64{-1, 0},
			want: "bounds [-1, 0] outside block [0, 101)",
		},
		{
			name: "chunk starts at upper bound", times: []int64{101},
			want: "bounds [101, 101] outside block [0, 101)",
		},
		{
			name: "chunk ends at upper bound", times: []int64{100, 101},
			want: "bounds [100, 101] outside block [0, 101)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := tc.labels
			if ls == nil {
				ls = []prom.Label{{Name: prom.NameLabel, Value: "up"}}
			}
			ts := tc.times
			if ts == nil {
				ts = []int64{10, 11}
			}
			series := []testSeries{{labels: ls, times: [][]int64{ts}}}
			if tc.pad {
				// The index writer caps each label's use count at the number
				// of series. A second series lets it write the duplicate.
				series = append(series, testSeries{
					labels: []prom.Label{{Name: "zz", Value: "1"}},
					times:  [][]int64{{20}},
				})
			}
			dir := writeSourceBlock(t, blockBounds{min: 0, max: 101}, series, tc.badRef)
			report, err := VerifySourceBlock(t.Context(), dir, testTenant)
			if err == nil || !strings.Contains(err.Error(), tc.want) || report != (SourceReport{}) {
				t.Fatalf("report = %+v, error = %v, want empty report and %q", report, err, tc.want)
			}
		})
	}
}

func TestVerifySourceMetadata(t *testing.T) {
	dir := filepath.Join(t.TempDir(), testBlockID.String())
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, field string
		value       any
		want        string
	}{
		{"missing zero lower bound", "minTime", nil, "missing block time bounds"},
		{"empty time range", "maxTime", 0, "invalid block time bounds [0, 0)"},
		{"reversed time range", "maxTime", -1, "invalid block time bounds [0, -1)"},
		{"unsupported version", "version", 2, "unsupported TSDB block version 2"},
		{"ULID mismatch", "ulid", ulid.ULID{15: 2}.String(), "does not match directory name"},
		{"invalid ULID", "ulid", strings.Repeat("!", 26), "block ULID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := map[string]any{"ulid": testBlockID, "version": 1, "minTime": 0, "maxTime": 101}
			if tc.value == nil {
				delete(fields, tc.field)
			} else {
				fields[tc.field] = tc.value
			}
			writeTestMeta(t, dir, fields)
			if _, err := VerifySourceBlock(t.Context(), dir, testTenant); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestVerifySourceCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := VerifySourceBlock(ctx, t.TempDir(), testTenant); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context cancellation", err)
	}
}
