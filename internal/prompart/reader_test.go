package prompart

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestSelectImportedRunUnion(t *testing.T) {
	root := t.TempDir()
	importBlock := func(src string) BatchImportReport {
		t.Helper()
		report, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: src, Root: root, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
		})
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	left := importFixture(t)
	right := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{0, 20}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), pointBits{0, 42}, pointBits{15, 99})},
		},
	}, nil)
	report := importBlock(left)
	importBlock(right)
	if report.Parts < 2 {
		t.Fatalf("fixture produced %d parts", report.Parts)
	}
	sources := [][]oracleSeries{readTSDBOracle(t, left), readTSDBOracle(t, right)}
	readers := []*Reader{
		openTestReader(t, root, ReaderOptions{}),
		openTestReader(t, root, ReaderOptions{PostingsCacheBytes: 16 << 10, BlocksCacheBytes: 1 << 20}),
	}
	// Once opened, queries use the pinned file handles and exact snapshot.
	if err := os.Rename(ImportedRoot(root), filepath.Join(root, "moved")); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []prom.Matcher
	}{
		{name: "both blocks", start: -10, end: 15},
		{name: "regexp", start: 0, end: 4, matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "alpha|gamma", Type: "=~"}}},
		{name: "absent label", start: -10, end: 10, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Value: "gamma", Type: "!="},
			{Name: "optional", Value: "", Type: "="},
		}},
		{name: "metric complement", start: -10, end: 15, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Value: "beta|gamma", Type: "!~"},
		}},
		{name: "negative and absent label regexp", start: -10, end: 15, matchers: []prom.Matcher{
			{Name: "optional", Value: ".+", Type: "!~"},
		}},
		{name: "window touches two chunks", start: 1, end: 2},
		{name: "window between samples in a chunk", start: 8, end: 9},
		{name: "tombstone", start: 7, end: 7},
		{name: "outside blocks", start: 20, end: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := make([]*labels.Matcher, 0, len(tc.matchers))
			for _, m := range tc.matchers {
				compiled, err := m.Compile()
				if err != nil {
					t.Fatal(err)
				}
				ms = append(ms, compiled)
			}
			want := readMergedOracle(t, tc.start, tc.end, ms, sources...)
			req := prom.SelectRequest{Tenant: testTenant, Start: tc.start, End: tc.end, Matchers: tc.matchers}
			for i, r := range readers {
				for range i + 1 { // Repeat the indexed select with populated caches.
					rows, err := r.Select(t.Context(), req)
					if err != nil {
						t.Fatal(err)
					}
					if got := rawTestRows(rows); !equalRawTestRows(got, want) {
						t.Fatalf("reader %d select = %+v, TSDB = %+v", i, got, want)
					}
				}
			}
		})
	}
	for _, r := range readers {
		rows, err := r.Select(t.Context(), prom.SelectRequest{Tenant: "another-tenant", Start: -10, End: 10})
		if err != nil || len(rows) != 0 {
			t.Fatalf("select for another tenant = %v, %v", rows, err)
		}
	}
}

func rawTestRows(rows []prom.SelectSeries) []RawSeries {
	out := make([]RawSeries, 0, len(rows))
	for _, row := range rows {
		raw := RawSeries{Labels: row.Labels}
		for _, point := range row.Samples {
			raw.Samples = append(raw.Samples, RawSample{
				Timestamp: point.Timestamp, StartTimestamp: point.StartTimestamp,
				FloatBits: strconv.FormatUint(math.Float64bits(point.Value), 16),
			})
		}
		out = append(out, raw)
	}
	return out
}

func equalRawTestRows(got, want []RawSeries) bool {
	return slices.EqualFunc(got, want, func(got, want RawSeries) bool {
		return labels.Equal(got.Labels, want.Labels) && reflect.DeepEqual(got.Samples, want.Samples)
	})
}

func frameSpanningSource(t *testing.T) string {
	t.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	series := make([]testSeries, 3)
	for i, name := range []string{"alpha", "beta", "gamma"} {
		row := testSeries{labels: []prom.Label{{Name: prom.NameLabel, Value: name}}}
		for c := range 12 {
			points := make([]pointBits, 500)
			for j := range points {
				points[j] = pointBits{int64(c*500 + j), rng.Uint64()}
			}
			row.chunks = append(row.chunks, floatChunk(t, chunkenc.NewXORChunk(), points...))
		}
		series[i] = row
	}
	src := writeSourceBlock(t, blockBounds{0, 6000}, series, nil)
	return src
}

func TestSelectAcrossDataFrames(t *testing.T) {
	t.Parallel()
	src := frameSpanningSource(t)
	report := runBatchFixture(t, src, 3, DefaultPartBytes)
	compact, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: 3, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataCompact,
	})
	if err != nil {
		t.Fatal(err)
	}
	m := prom.Matcher{Name: prom.NameLabel, Value: "beta", Type: "="}
	compiled, err := m.Compile()
	if err != nil {
		t.Fatal(err)
	}
	want := readMergedOracle(t, 11, 5888, []*labels.Matcher{compiled}, readTSDBOracle(t, src))
	for _, test := range []struct {
		name    string
		options ReaderOptions
		part    string
	}{
		{"default", ReaderOptions{}, report.Inventory},
		{"borrowed", ReaderOptions{RowReadBytes: 128 << 10}, report.Inventory},
		{"cached", ReaderOptions{RowReadBytes: 128 << 10, BlocksCacheBytes: 1 << 20}, report.Inventory},
		{"compact cached", ReaderOptions{BlocksCacheBytes: 1 << 20}, compact.Inventory},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := openTestReader(t, test.part, test.options)
			row := reader.blocks[0].parts[0].runs[1]
			if row.Offset/dataBlockSize == (row.Offset+row.Bytes-1)/dataBlockSize {
				t.Fatal("fixture's selected row must cross a data frame boundary")
			}
			rows, err := reader.Select(t.Context(), prom.SelectRequest{
				Tenant: testTenant, Start: 11, End: 5888, Matchers: []prom.Matcher{m},
			})
			if err != nil || !equalRawTestRows(rawTestRows(rows), want) {
				t.Fatalf("frame-spanning select differs from source TSDB: %v", err)
			}
		})
	}
}

func TestSelectCancellationAndClose(t *testing.T) {
	report := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes)
	for _, test := range []struct {
		name    string
		options ReaderOptions
	}{
		{"scan", ReaderOptions{}},
		{"indexed miss", ReaderOptions{PostingsCacheBytes: 32 << 10}},
		{"indexed hit", ReaderOptions{PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := openTestReader(t, report.Inventory, test.options)
			req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
			if test.name == "indexed hit" {
				if _, err := r.Select(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			}
			testSelectCancellationAndClose(t, r, req)
		})
	}
}

func testSelectCancellationAndClose(t *testing.T, r *Reader, req prom.SelectRequest) {
	t.Helper()
	cancelable, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &pausedSelectContext{Context: cancelable, entered: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		rows, err := r.Select(ctx, req)
		if !errors.Is(err, context.Canceled) || rows != nil {
			t.Errorf("canceled select = %v, %v", rows, err)
		}
	}()
	<-ctx.entered
	if r.mu.TryLock() {
		r.mu.Unlock()
		t.Error("Select did not pin the snapshot")
	}
	closed := make(chan error, 1)
	go func() { closed <- r.Close() }()
	cancel()
	close(ctx.resume)
	<-done
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if rows, err := r.Select(t.Context(), req); !errors.Is(err, os.ErrClosed) || rows != nil {
		t.Fatalf("closed select = %v, %v", rows, err)
	}
}

// Pause at the first row, after Select has taken the snapshot lock.
type pausedSelectContext struct {
	context.Context
	entered, resume chan struct{}
	checks          int
}

func (c *pausedSelectContext) Err() error {
	c.checks++
	if c.checks == 2 {
		close(c.entered)
		<-c.resume
	}
	return c.Context.Err()
}
