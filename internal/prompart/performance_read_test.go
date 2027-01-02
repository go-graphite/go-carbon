package prompart

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/require"
)

type perfFrameReader struct {
	*bytes.Reader
	reads int
}

func (r *perfFrameReader) ReadAt(dst []byte, offset int64) (int, error) {
	r.reads++
	return r.Reader.ReadAt(dst, offset)
}

func perfFrame(t *testing.T) (*partFrameReader, *perfFrameReader, []byte, int64) {
	t.Helper()
	var encoded bytes.Buffer
	writer, err := newPartFrameWriter(&encoded)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.enc.Close()) })
	raw := bytes.Repeat([]byte("request_total;zone=west\n"), 128)
	_, err = writer.Write(raw)
	require.NoError(t, err)
	require.NoError(t, writer.flush())
	size := int64(encoded.Len())
	reader, err := newPartFrameReader(&encoded)
	require.NoError(t, err)
	t.Cleanup(reader.dec.Close)
	return reader, &perfFrameReader{Reader: bytes.NewReader(encoded.Bytes())}, raw, size
}

// spec: A warmed verified Prometheus frame decoder borrows its output with 0 heap allocations.
func TestPerfVerifiedFrameScratch(t *testing.T) {
	reader, input, raw, end := perfFrame(t)
	if allocs := testing.AllocsPerRun(10, func() {
		got, err := reader.decodeVerifiedLocalFrame(input, 0, end, uint32(len(raw)), false)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("decoded %d bytes, error %v", len(got), err)
		}
	}); !raceDetector && allocs != 0 {
		t.Fatalf("borrowed frame allocated %.1f times", allocs)
	}
}

// spec: Reading a verified local Prometheus frame uses 1 positional read for its header and payload.
func TestPerfVerifiedFrameRead(t *testing.T) {
	reader, input, raw, end := perfFrame(t)
	got, err := reader.decodeVerifiedLocalFrame(input, 0, end, uint32(len(raw)), false)
	require.NoError(t, err)
	require.Equal(t, raw, got)
	require.Equal(t, 1, input.reads)
}

// spec: Prometheus intake index encoding takes at most 90% of ordinary part encoding time on the multi-frame fixture and preserves every index byte on readback.
func TestPerfIntakeIndexEncoder(t *testing.T) {
	var raw []byte
	for row := 0; len(raw) < dataBlockSize+4096; row++ {
		symbols := [...]int{row % 16, row / 32, row / 128, row % 32, row % 13}
		raw = binary.AppendUvarint(raw, uint64(len(symbols)))
		for _, id := range symbols {
			raw = binary.AppendUvarint(raw, uint64(id))
		}
		raw = binary.AppendUvarint(raw, uint64(18*row))
	}
	write := func(writer *partFrameWriter, raw []byte) {
		_, err := writer.Write(raw)
		require.NoError(t, err)
		require.NoError(t, writer.flush())
	}
	var encoded bytes.Buffer
	intake, err := newIntakeIndexFrameWriter(&encoded)
	require.NoError(t, err)
	defer intake.enc.Close()
	write(intake, raw)
	reader, err := newPartFrameReader(&encoded)
	require.NoError(t, err)
	defer reader.dec.Close()
	decoded, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, raw, decoded)
	if raceDetector {
		return
	}
	intake.w = io.Discard
	ordinary, err := newPartFrameWriter(io.Discard)
	require.NoError(t, err)
	defer ordinary.enc.Close()
	write(ordinary, raw)
	measure := func(writer *partFrameWriter) time.Duration {
		start := time.Now()
		for range 64 {
			write(writer, raw)
		}
		return time.Since(start)
	}
	intakeTime, ordinaryTime := measure(intake), measure(ordinary)
	for range 4 {
		intakeTime = min(intakeTime, measure(intake))
		ordinaryTime = min(ordinaryTime, measure(ordinary))
	}
	if intakeTime > 9*ordinaryTime/10 {
		t.Fatalf("intake index encoding took %s versus %s for ordinary part encoding (budget: 90%%)", intakeTime, ordinaryTime)
	}
}

// spec: A warmed compressed Prometheus checkpoint reuses both buffers for a second index and takes at most 36 heap allocations.
func TestPerfCompressedCheckpointScratch(t *testing.T) {
	keys := sealIndexKeys(256)
	part := sealedPart{index: compactFloatIndex(buildSealTestIndex(t.Context(), keys)), runs: make([]run, len(keys))}
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	var scratch floatIndexCheckpointScratch
	write := func() {
		if err := writeFloatIndexCheckpoint(t.Context(), root, v2part.Digest{1}, &part, &scratch); err != nil {
			t.Fatal(err)
		}
	}
	write()
	require.NotEmpty(t, scratch.raw)
	require.NotEmpty(t, scratch.packed)
	raw, packed := &scratch.raw[0], &scratch.packed[0]
	allocs := testing.AllocsPerRun(5, write)
	if allocs > 36 || raw != &scratch.raw[0] || packed != &scratch.packed[0] {
		t.Fatalf("checkpoint allocated %.1f times or replaced its scratch", allocs)
	}
}

// spec: Scanning a fully buffered Prometheus sparse row key copies 0 label bytes and takes 0 warmed heap allocations.
func TestPerfBufferedSparseRowKeys(t *testing.T) {
	key := appendSourceRowKey(nil, []prom.Label{{Name: "metric", Value: "network"}, {Name: "zone", Value: "north"}})
	var source bytes.Reader
	buffer := bufio.NewReaderSize(&source, 128)
	var scratch sourceRowKeyScratch
	if allocs := testing.AllocsPerRun(30, func() {
		source.Reset(key)
		buffer.Reset(&source)
		if err := scratch.readBuffered(buffer); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("buffered row scan allocated %.1f times", allocs)
	}
	require.Empty(t, scratch.storage, "row text copied into scratch")
	require.Equal(t, key, scratch.text)
}

// spec: Adjacent Prometheus seal rows reuse 2 symbol IDs for an unchanged label pair without looking them up again.
func TestPerfAdjacentSealSymbols(t *testing.T) {
	builder, err := newCountedSealQueryIndexBuilder(t.Context(), 2, 2)
	require.NoError(t, err)
	key := labels.FromStrings(prom.NameLabel, "requests_total")
	first := builder.appendSealRowKey(nil, key)
	clear(builder.symbols)
	second := builder.appendSealRowKey(nil, key)
	require.Equal(t, first, second)
	require.Empty(t, builder.symbols, "repeated pair reached the interning map")
	require.Equal(t, builder.index.pairs[:2], builder.index.pairs[2:])
}

type perfLabelSeries struct {
	storage.Series
	labelReads int
}

func (s *perfLabelSeries) Labels() labels.Labels {
	s.labelReads++
	return s.Series.Labels()
}

// spec: Merging repeated Prometheus float seal labels uses 1 label materialization per input row for heap comparisons.
func TestPerfImportedMergeLabelReads(t *testing.T) {
	var sets []storage.SeriesSet
	var rows []*perfLabelSeries
	for id := range 8 {
		row := &perfLabelSeries{Series: &storage.SeriesEntry{Lset: labels.FromStrings("id", fmt.Sprint(8-id))}}
		rows = append(rows, row)
		sets = append(sets, &importedSeriesSet{remaining: []storage.Series{row}})
	}
	merge := newImportedMerge(sets)
	count := 0
	for merge.next() {
		_, _ = merge.at()
		count++
	}
	require.Equal(t, len(rows), count)
	for _, row := range rows {
		require.Equal(t, 1, row.labelReads)
	}
}

// spec: A streamed Prometheus history merge borrows at most 1 row per overlapping block.
func TestPerfHistoryBorrowedRows(t *testing.T) {
	blocks := []*mimirblocks.Block{{}, {}, {}}
	var borrowed, peak, produced int
	scan := func(_ *mimirblocks.Block, id int, yield func(storage.Series) bool) error {
		for ordinal := range 6 {
			row := storage.SeriesEntry{Lset: labels.FromStrings("id", fmt.Sprintf("%02d", ordinal*len(blocks)+id))}
			borrowed++
			produced++
			peak = max(peak, borrowed)
			more := yield(&row)
			borrowed--
			if !more {
				return errStopSelectRows
			}
		}
		return nil
	}
	plan := selectPlan{window: sourceWindow{-1, 1}}
	err := visitOrderedHistorySets(t.Context(), blocks, plan, scan, func(sets []storage.SeriesSet) error {
		for _, set := range sets {
			require.True(t, set.Next())
		}
		require.Equal(t, len(blocks), produced, "scans ran ahead of their borrowed rows")
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, len(blocks), peak)
	require.Zero(t, borrowed)
}

func perfImportedRows(t *testing.T, rows, perRow int) (*Reader, selectPlan) {
	t.Helper()
	return openTestReader(t, perfImportedRowsDir(t, rows, perRow), ReaderOptions{}), selectPlan{window: sourceWindow{0, 6 * 60 * 60 * 1000}}
}

func perfImportedRowsDir(t *testing.T, rows, perRow int) string {
	t.Helper()
	fixture := make([]testSeries, rows)
	values := make([]pointBits, perRow)
	for i := range values {
		values[i] = pointBits{int64(i), 0x3ff0000000000000}
	}
	chunk := floatChunk(t, chunkenc.NewXORChunk(), values...)
	for i := range fixture {
		fixture[i] = testSeries{labels: []prom.Label{{Name: prom.NameLabel, Value: "metric"}, {Name: "row", Value: fmt.Sprintf("%04d", i)}}}
	}
	const sixHours = 6 * 60 * 60 * 1000
	source := writeSourceBlockIn(t, t.TempDir(), testBlockID, blockBounds{-1, sixHours + 2}, fixture, nil, chunks.Meta(chunk))
	root := t.TempDir()
	report, err := ImportBatch(t.Context(), BatchImportOptions{Source: source, Root: root, Tenant: testTenant, BatchSeries: rows, PartBytes: DefaultPartBytes})
	require.NoError(t, err)
	return report.Inventory
}

// spec: A pushed Prometheus sample range spanning 6 hours uses 0 background decode lanes.
func TestPerfLongPushedRangeLanes(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	reader, plan := perfImportedRows(t, 1024, 1)
	reader.workers.max = 4
	var count int
	plan.visitSamples = func(_ labels.Labels, _ []sample) bool {
		count++
		require.Zero(t, reader.workers.extra.Load(), "long range reserved background lanes")
		return true
	}
	_, err := reader.selectBlock(t.Context(), &reader.blocks[0], plan, &queryAccounting{})
	require.NoError(t, err)
	require.Equal(t, 1024, count)
}

// spec: A single local Prometheus Select batch delivers its 1 pushed row with at most 14 heap allocations.
func TestPerfSinglePushedBatchScratch(t *testing.T) {
	reader, plan := perfImportedRows(t, 1, 1)
	parts := reader.blocks[0].parts
	var seen int
	plan.visitSamples = func(_ labels.Labels, samples []sample) bool {
		seen += len(samples)
		return true
	}
	if allocs := testing.AllocsPerRun(15, func() {
		seen = 0
		_, err := reader.selectLocalBatches(t.Context(), parts, 2, plan, &queryAccounting{})
		if err != nil || seen != 1 {
			t.Fatalf("Select delivered %d points, error %v", seen, err)
		}
	}); !raceDetector && allocs > 14 {
		t.Fatalf("single batch took %.0f allocations, want at most 14", allocs)
	}
}

// spec: A pushed Prometheus Select lane buffers at most 8,192 points across ordinary rows in a 512-row batch.
func TestPerfPushedLaneBuffer(t *testing.T) {
	reader, plan := perfImportedRows(t, 33, 256)
	part := reader.blocks[0].parts[0]
	batch := selectBatch{part: part, ready: make(chan bool), consumed: make(chan struct{})}
	err := part.visitSelectRows(t.Context(), plan, reader.caches, func(ordinal int, run run) error {
		batch.input = append(batch.input, selectSourceRow{ordinal, run})
		return nil
	})
	require.NoError(t, err)
	plan.visitSamples = func(labels.Labels, []sample) bool { return true }
	batch.done.Go(func() { batch.scan(t.Context(), plan, reader.caches, prom.QueryLimits{}, false, 0) })
	var sizes []int
	for final := range batch.ready {
		sizes = append(sizes, len(batch.samples))
		batch.consumed <- struct{}{}
		if final {
			break
		}
	}
	batch.done.Wait()
	require.NoError(t, batch.err)
	require.Equal(t, []int{8192, 256}, sizes)
	require.Equal(t, 512, selectBatchRows)
}

// spec: A grouped Prometheus range stream stops reading after 1 row when the consumer rejects it.
func TestPerfGroupedStreamStopsAtRow(t *testing.T) {
	reader, plan := perfImportedRows(t, 8, 3)
	var count int
	plan.visitSamples = func(labels.Labels, []sample) bool { count++; return false }
	var accounting queryAccounting
	rows, err := reader.selectBlock(t.Context(), &reader.blocks[0], plan, &accounting)
	if !errors.Is(err, errStopSelectRows) || len(rows) != 0 || count != 1 {
		t.Fatalf("grouped stream delivered %d callbacks, %d retained rows, error %v", count, len(rows), err)
	}
}

// spec: A batch Prometheus import holds 0 source chunk readers between batches when descriptors permit it.
func TestPerfBatchImportChunkResidency(t *testing.T) {
	dir := importFixture(t)
	if !batchChunkReadersFit(filepath.Join(dir, "chunks")) {
		t.Skip("source chunk readers require descriptor headroom on Linux or Darwin")
	}
	source, err := openSource(dir, true)
	require.NoError(t, err)
	t.Cleanup(func() { source.close() })
	require.Nil(t, source.chunks)
	for range 2 {
		require.NoError(t, source.openPartChunks())
		require.NotNil(t, source.chunks)
		require.NoError(t, source.closePartChunks())
		require.Nil(t, source.chunks)
	}
}

// spec: Encoding a singleton Prometheus scalar sample into reserved storage takes 0 heap allocations.
func TestPerfScalarSealSingleton(t *testing.T) {
	floats := []points.Point{{Timestamp: 1000, Value: 2.5}}
	dst := make([]byte, 0, 128)
	mixed, err := appendSeriesRun(nil, []sample{{Timestamp: 1000, Value: 2.5}})
	require.NoError(t, err)
	if allocs := testing.AllocsPerRun(30, func() {
		got, err := appendScalarSeriesRun(dst[:0], floats)
		if err != nil || !slices.Equal(got, mixed) {
			t.Fatalf("singleton encoding %x, error %v; want %x", got, err, mixed)
		}
	}); allocs != 0 {
		t.Fatalf("singleton scalar encoder allocated %.1f times", allocs)
	}
}
