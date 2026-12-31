package prompart

import (
	"bytes"
	"errors"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestFloatArchiveHistoryCutover(t *testing.T) {
	ctx := t.Context()
	cutover := int64(dayMS)
	name := string(prom.AppendValidatedName(nil, testTenant, "shared", nil))
	old := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{cutover - 2, cutover + 3}, []testSeries{{
		labels: []prom.Label{{Name: prom.NameLabel, Value: "shared"}},
		chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(),
			pointBits{cutover - 1, math.Float64bits(1)},
			pointBits{cutover, math.Float64bits(99)},
			pointBits{cutover + 1, math.Float64bits(99)})},
	}}, nil)
	history, err := OpenHistorySources(ctx, map[string]HistorySource{
		testTenant: {FileBucket: filepath.Dir(old), CutoverMS: &cutover},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	cutoverReader, ok := history.CutoverReader(testTenant, reader)
	if !ok {
		t.Fatal("no combined history and writable reader")
	}
	root := t.TempDir()
	id := v2part.PartID{1}
	add := func(ts int64, value float64) FloatHead {
		t.Helper()
		head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{{Timestamp: ts, Value: value}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		reader.AppendFloatHead(head)
		return head
	}
	check := func(want ...float64) {
		t.Helper()
		req := prom.SelectRequest{Tenant: testTenant, Start: cutover - 1, End: cutover + 2}
		rows, err := cutoverReader.SelectWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil || len(rows) != 1 || len(rows[0].Samples) != len(want) {
			t.Fatalf("read got %v, %v", rows, err)
		}
		for i, got := range rows[0].Samples {
			if got.Timestamp != cutover-1+int64(i) || got.Value != want[i] {
				t.Fatalf("sample %d: %+v, want %g", i, got, want[i])
			}
		}
		// The same carbonserver path also supplies packed selects.
		packed, err := cutoverReader.SelectPackedWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil {
			t.Fatal(err)
		}
		var a, b bytes.Buffer
		if err := errors.Join(prom.WriteSelectResponse(ctx, &a, rows), prom.WriteSelectResponse(ctx, &b, packed)); err != nil {
			t.Fatal(err)
		}
		if a.Len() == 0 || b.Len() == 0 {
			t.Fatal("missing encoded select response")
		}
	}

	h := add(cutover, 2)
	check(1, 2)
	one, err := PublishFloatSeal(ctx, filepath.Join(root, "first"), id, 1, 1, h, false)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(one, 0)
	h = add(cutover+1, 3)
	check(1, 2, 3)
	two, err := PublishFloatSeal(ctx, filepath.Join(root, "second"), id, 2, 2, h, false)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(two, 0)
	add(cutover+2, 4)
	check(1, 2, 3, 4)

	archive, committed, err := PublishFloatArchive(ctx, filepath.Join(root, "archive"), id, 1, 2, []FloatSeal{one, two}, false, nil)
	if err != nil || !committed {
		t.Fatalf("archive committed=%v err=%v", committed, err)
	}
	if len(archive.blocks) != 1 || archive.blocks[0].manifest.SourceBounds != (sourceBounds{cutover, cutover + ownerChunkRange}) {
		t.Fatalf("unexpected archive block: %+v", archive.blocks)
	}
	if bounds := archive.blocks[0].parts[0].desc.SourceBounds; bounds != (sourceBounds{cutover, cutover + dayMS}) {
		t.Fatalf("unexpected archive retention bounds: %+v", bounds)
	}
	if err := reader.InstallFloatArchive(archive, 2); err != nil {
		t.Fatal(err)
	}
	check(1, 2, 3, 4)
}

func TestFloatArchiveBlockDiscoveryAndChunkLimits(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	id := v2part.PartID{1}
	start := int64(dayMS)
	name := func(metric string) string {
		return string(prom.AppendValidatedName(nil, testTenant, metric, nil))
	}
	var dense []points.Point
	for i := int64(1); i <= 230; i++ {
		dense = append(dense, points.Point{Timestamp: start + 1000*i, Value: float64(i % 11)})
	}
	var seals []FloatSeal
	for i, rows := range [][]prom.WriteSeries{
		{{Name: name("dense"), Data: dense[:60]}, {Name: name("tiny"), Data: []points.Point{{Timestamp: start + 1}}}},
		{{Name: name("dense"), Data: dense[60:160]}, {Name: name("tiny"), Data: []points.Point{{Timestamp: start + 2}}}},
		{{Name: name("dense"), Data: dense[160:]}, {Name: name("tiny"), Data: []points.Point{{Timestamp: start + 3}}},
			{Name: name("other"), Data: []points.Point{{Timestamp: start + 2*ownerChunkRange + 1}}}},
	} {
		head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{testTenant: rows})
		if err != nil {
			t.Fatal(err)
		}
		n := uint64(i + 1)
		seal, err := PublishFloatSeal(ctx, filepath.Join(root, string(rune('a'+i))), id, n, n, head, true)
		if err != nil {
			t.Fatal(err)
		}
		defer seal.Close()
		seals = append(seals, seal)
	}
	dir := filepath.Join(root, "archive")
	archive, committed, err := PublishFloatArchive(ctx, dir, id, 1, 3, seals, true, nil)
	if err != nil || !committed {
		t.Fatalf("archive committed=%v err=%v", committed, err)
	}
	reopened, err := OpenFloatArchive(ctx, dir, id, 1, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	for i, source := range []FloatSeal{archive, reopened} {
		reader := NewFloatReader(ReaderOptions{})
		defer reader.Close()
		if err := reader.InstallFloatArchive(source, 0); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			offset int64
			want   []string
		}{
			{0, nil},
			{20, []string{"dense", "tiny"}},
			{ownerChunkRange + 20, nil},
			{2*ownerChunkRange + 20, []string{"other"}},
		} {
			stamp := start + tc.offset
			got, err := reader.DiscoverLabels(ctx, prom.SelectRequest{Tenant: testTenant, Start: stamp, End: stamp, Label: prom.NameLabel}, prom.QueryLimits{})
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("reader %d, offset %d: values %v, %v; want %v", i, tc.offset, got, err, tc.want)
			}
		}

		req := prom.SelectRequest{Tenant: testTenant, Start: start + 1, End: start + 3,
			Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "tiny", Type: "="}}}
		rows, _, err := reader.SelectSourceChunks(ctx, req, prom.QueryLimits{MaxFetchedChunks: 1}, 0)
		if err != nil || len(rows) != 1 || len(rows[0].Chunks) != 1 {
			t.Fatalf("reader %d: tiny chunks %v, %v", i, rows, err)
		}
		req.Matchers[0].Value = "dense"
		req.Start, req.End, req.LabelsOnly = start+128500, start+128500, true
		series, err := reader.SelectWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil || len(series) != 1 {
			t.Fatalf("reader %d: series in the native chunk gap %v, %v", i, series, err)
		}
		req.Start, req.End, req.LabelsOnly = start+1000, start+230000, false
		if _, _, err := reader.SelectSourceChunks(ctx, req, prom.QueryLimits{MaxFetchedChunks: 1}, 0); err == nil {
			t.Fatalf("reader %d: accepted a one-chunk cap for dense series", i)
		}
	}

	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	for i, bounds := range [][2]int{{0, 2}, {2, 3}} {
		path := filepath.Join(root, "fragment"+string(rune('a'+i)))
		part, committed, err := PublishFloatArchive(ctx, path, id, uint64(bounds[0]+1), uint64(bounds[1]), seals[bounds[0]:bounds[1]], true, nil)
		if err != nil || !committed {
			t.Fatalf("archive fragment %d committed=%v err=%v", i, committed, err)
		}
		if err := reader.InstallFloatArchive(part, 0); err != nil {
			t.Fatal(err)
		}
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: start + 1, End: start + 3,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "tiny", Type: "="}}}
	limit := prom.QueryLimits{MaxFetchedChunks: 1}
	raw, _, err := reader.SelectSourceChunks(ctx, req, limit, 0)
	if err != nil || len(raw) != 1 || len(raw[0].Chunks) != 1 {
		t.Fatalf("split archive native chunk = %v, %v", raw, err)
	}
	samples, err := reader.SelectWithLimits(ctx, req, limit)
	if err != nil || len(samples) != 1 || len(samples[0].Samples) != 3 {
		t.Fatalf("split archive sample read = %v, %v", samples, err)
	}
	if got, err := reader.DiscoverLabels(ctx, req, prom.QueryLimits{MaxFetchedSeries: 1}); err != nil || !slices.Equal(got, []string{prom.NameLabel}) {
		t.Fatalf("split archive names = %v, %v", got, err)
	}
	t.Run("encoded bytes and block rejection", func(t *testing.T) {
		_, size, err := reader.SelectSourceChunks(ctx, req, limit, 1<<20)
		if err != nil || size <= 1 {
			t.Fatalf("split archive chunk bytes = %d, %v", size, err)
		}
		rows, got, err := reader.SelectWithChunkBytes(ctx, req, limit, size)
		if err != nil || got != size || len(rows) != 1 || len(rows[0].Samples) != 3 {
			t.Fatalf("split archive sample read at byte cap = %v, %d, %v", rows, got, err)
		}
		_, _, sampleErr := reader.SelectWithChunkBytes(ctx, req, limit, size-1)
		_, _, chunkErr := reader.SelectSourceChunks(ctx, req, limit, size-1)
		for _, err := range []error{sampleErr, chunkErr} {
			var limitErr *prom.QueryLimitError
			var headErr *HeadQueryLimitError
			if !errors.As(err, &limitErr) || limitErr.Reason != prom.FetchedChunkBytesLimit || errors.As(err, &headErr) {
				t.Fatalf("split archive byte rejection = %v, want store chunk-byte limit", err)
			}
		}
	})
	t.Run("series discovery counts archive chunks", func(t *testing.T) {
		req := req
		req.Matchers = []prom.Matcher{{Name: prom.NameLabel, Value: "dense", Type: "="}}
		req.Start, req.End, req.LabelsOnly = start+1000, start+230000, true
		_, err := reader.SelectWithLimits(ctx, req, limit)
		var limitErr *prom.QueryLimitError
		var headErr *HeadQueryLimitError
		if !errors.As(err, &limitErr) || limitErr.Reason != prom.FetchedChunksLimit || errors.As(err, &headErr) {
			t.Fatalf("split archive discovery rejection = %v, want store chunk limit", err)
		}
	})
	t.Run("head discovery does not charge archive budget", func(t *testing.T) {
		name := name("tiny")
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{
				{Timestamp: start + 4},
				{Timestamp: start + ownerChunkRange + 4},
			}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		reader.AppendFloatHead(head)
		req := req
		req.LabelsOnly, req.End = true, start+ownerChunkRange+4
		rows, err := reader.SelectWithLimits(ctx, req, prom.QueryLimits{MaxFetchedChunks: 1, MaxFetchedSeries: 1})
		if err != nil || len(rows) != 1 {
			t.Fatalf("split archive with writable head = %v, %v", rows, err)
		}
		got, err := reader.DiscoverLabels(ctx, req, prom.QueryLimits{MaxFetchedSeries: 1})
		if err != nil || !slices.Equal(got, []string{prom.NameLabel}) {
			t.Fatalf("filtered names with writable head = %v, %v", got, err)
		}
	})
}

func TestFloatArchiveLateChunkOverlaps(t *testing.T) {
	points := make([]sample, 100)
	order := make([]int64, 0, len(points))
	for i := range points {
		points[i] = sample{Timestamp: int64(i + 1), Value: float64(i)}
	}
	for _, rows := range [][]sample{points[60:], points[:60]} {
		for _, point := range rows {
			order = append(order, point.Timestamp)
		}
	}
	got, err := archiveLateSourceRun(t.Context(), points, 1, order)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.chunks) != 1 {
		t.Fatalf("got %d late chunks, want 1", len(got.chunks))
	}
	chunk := got.chunks[0]
	if chunk.MinTime != 1 || chunk.MaxTime != 100 || chunk.Chunk.NumSamples() != 100 {
		t.Fatalf("got range [%d, %d] with %d samples", chunk.MinTime, chunk.MaxTime, chunk.Chunk.NumSamples())
	}
}

func TestFloatArchiveChunkAcrossWritableBoundary(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	id := v2part.PartID{1}
	start := int64(dayMS)
	name := string(prom.AppendValidatedName(nil, testTenant, "split", nil))
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	var seals []FloatSeal
	for i, offset := range []int64{1000, 2000, 4000} {
		head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{{Timestamp: start + offset}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		n := uint64(i + 1)
		seal, err := PublishFloatSeal(ctx, filepath.Join(root, string(rune('a'+i))), id, n, n, head, true)
		if err != nil {
			t.Fatal(err)
		}
		reader.InstallFloatSeal(seal, 0)
		seals = append(seals, seal)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: start + 3000, End: start + 3000, LabelsOnly: true}
	checkMembership := func() {
		t.Helper()
		rows, err := reader.SelectWithLimits(ctx, req, prom.QueryLimits{})
		if err != nil || len(rows) != 1 {
			t.Fatalf("series in chunk gap = %v, %v", rows, err)
		}
	}
	checkMembership()
	archive, committed, err := PublishFloatArchive(ctx, filepath.Join(root, "archive"), id, 1, 2, seals[:2], true, nil)
	if err != nil || !committed {
		t.Fatalf("archive committed=%v err=%v", committed, err)
	}
	if err := reader.InstallFloatArchive(archive, 2); err != nil {
		t.Fatal(err)
	}
	checkMembership()
	req.Start, req.End, req.LabelsOnly = start+1000, start+4000, false
	rows, err := reader.SelectWithLimits(ctx, req, prom.QueryLimits{MaxFetchedChunks: 1})
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != 3 {
		t.Fatalf("select across one logical chunk = %v, %v", rows, err)
	}
}
