package prompart

import (
	"fmt"
	"os"
	"testing"

	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/stretchr/testify/require"
)

// spec: A 1,023-row Prometheus regex shortlist makes 0 label-value posting seeks.
func TestPerfSmallRegexShortlist(t *testing.T) {
	index := mappedIndex{}
	candidate, refined, err := index.refinePairMatcher(t.Context(), []rowRange{{0, 1023}}, labels.MustNewMatcher(labels.MatchRegexp, "pod", "api-.+"))
	require.NoError(t, err)
	require.False(t, refined, "shortlist entered the absent-value posting lookup")
	require.Empty(t, candidate)
}

func perfIndexWords(words ...uint32) []byte {
	var out []byte
	for _, word := range words {
		out = imageOrder.AppendUint32(out, word)
	}
	return out
}

// spec: A 1,024-row Prometheus regex shortlist resolves 1 prefix posting despite 1,024 unrelated label values.
func TestPerfRegexPrefixPosting(t *testing.T) {
	index := mappedIndex{
		symbols: []byte("podapi-west"), symbolEnds: perfIndexWords(3, 11),
		pairNames: perfIndexWords(0, 1025), pairs: perfIndexWords(0, 1, 4),
		pairValueOrder: perfIndexWords(0), pairPostings: perfIndexWords(77),
	}
	for ordinal := uint32(1); ordinal <= 1024; ordinal++ {
		index.symbols = fmt.Appendf(index.symbols, "worker%04d", ordinal)
		index.symbolEnds = imageOrder.AppendUint32(index.symbolEnds, uint32(len(index.symbols)))
		index.pairs = append(index.pairs, perfIndexWords(0, ordinal+1, 4)...)
		index.pairValueOrder = imageOrder.AppendUint32(index.pairValueOrder, ordinal)
	}
	got, refined, err := index.refinePairMatcher(t.Context(), []rowRange{{0, 1024}}, labels.MustNewMatcher(labels.MatchRegexp, "pod", "api-.+"))
	require.NoError(t, err)
	require.True(t, refined)
	require.Equal(t, []rowRange{{77, 78}}, got)
}

// spec: A Prometheus mapped row with a known label position performs 0 label-name searches when the position still matches.
func TestPerfMappedLabelPosition(t *testing.T) {
	index := mappedIndex{symbols: []byte("apodwest"), symbolEnds: perfIndexWords(1, 4, 8)}
	tuple := imageTuple{data: perfIndexWords(0, 2, 1, 2), count: 2, idBytes: 4}
	var pos mappedLabelPosition
	require.Equal(t, "west", index.rowLabelValue(tuple, "pod", &pos))
	require.Equal(t, 2, pos.end)
	index.symbols[1] = 'x'
	require.Equal(t, "west", index.rowLabelValue(tuple, "pod", &pos), "repeated row resolved the label name again")
}

func perfImageSections(t *testing.T, rows int) [imageSections][]byte {
	t.Helper()
	dir := perfImportedRowsDir(t, rows, 2)
	input, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, input.Close()) })
	manifest := readBatchFixture(t, dir)
	entry := manifest.Parts[0]
	digest, err := entry.digest()
	require.NoError(t, err)
	part, err := openSealedPart(t.Context(), input, manifest, entry, true, localIndexCache{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, part.data.Close()) })
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	require.NoError(t, buildPartIndexImage(t.Context(), root, digest, &part))
	raw, err := root.ReadFile(indexImageName(digest))
	require.NoError(t, err)
	sections, err := parseIndexSections(raw, digest)
	require.NoError(t, err)
	return sections
}

// spec: An ungrouped compact Prometheus mapped index stores symbol IDs in 3 bytes each.
func TestPerfCompactTupleIDWidth(t *testing.T) {
	sections := perfImageSections(t, 1)
	require.Len(t, sections[imageTupleIDs], 4*3)
	require.Equal(t, perfIndexWords(4*3), sections[imageTupleEnds])
}

// spec: A 32-row Prometheus packed index group uses at most 384 bytes for runs and chunk bounds with one chunk per row.
func TestPerfPackedIndexBytes(t *testing.T) {
	sections := perfImageSections(t, 32)
	stored := len(sections[imageRuns]) + len(sections[imageChunkEnds]) + len(sections[imageChunkBounds])
	require.NotZero(t, stored)
	require.LessOrEqual(t, stored, 384)
}

// spec: A compact Prometheus packed chunk record omits the 32-byte legacy per-chunk digest.
func TestPerfCompactChunkRecordBytes(t *testing.T) {
	run, plan := perfPackedChunk(t)
	data := make([]sample, plan.chunks[0].packedCount)
	for index := range data {
		data[index] = sample{Timestamp: int64(index) * 10, Value: 1}
	}
	chunk, err := sourceXOR(data)
	require.NoError(t, err)
	run.chunks[0].Chunk = chunk
	var writer sourceChunkWriter
	legacy := writer.appendRun(nil, run, &partDescriptor{Version: localSourceVersion})
	compact := writer.appendRun(nil, run, &partDescriptor{Version: compactSourceVersion})
	require.Equal(t, 32, len(legacy)-len(compact))
}

func perfPackedChunk(t *testing.T) (sourceRun, sourceChunkPlan) {
	t.Helper()
	const count = 64
	data := make([]sample, count)
	for index := range data {
		data[index] = sample{Timestamp: int64(index) * 10, Value: 1}
	}
	chunk, err := sourceXOR(data)
	require.NoError(t, err)
	digest := sourceChunkDigest(chunkenc.EncXOR, chunk.Bytes())
	payload, err := appendSeriesRun(nil, data)
	require.NoError(t, err)
	end := data[len(data)-1].Timestamp
	return sourceRun{chunks: []sourceChunk{{Meta: chunks.Meta{MinTime: 0, MaxTime: end}, digest: digest[:]}}},
		sourceChunkPlan{window: sourceWindow{0, end}, chunks: []plannedSourceChunk{{0, chunkenc.EncXOR, count, payload}}}
}

// spec: A verified legacy Prometheus packed chunk returns 64 samples without retaining a reconstructed XOR chunk.
func TestPerfLegacyPackedSamples(t *testing.T) {
	run, plan := perfPackedChunk(t)
	var source sourceChunkReader
	var decoder sampleDecoder
	got, err := plan.decode(t.Context(), &source, &decoder, &run)
	require.NoError(t, err)
	require.Len(t, got, 64)
	require.Nil(t, run.chunks[0].Chunk, "legacy path retained the reconstructed XOR chunk")
}

// spec: A packed Prometheus scalar source run feeds 64 points through the float visitor without materializing a typed sample row.
func TestPerfPackedAggregateVisitor(t *testing.T) {
	reader := openTestReader(t, perfImportedRowsDir(t, 2, 64), ReaderOptions{BlocksCacheBytes: 1 << 20})
	plan := selectPlan{window: sourceWindow{0, 63}}
	var floats, typed int
	plan.visitFloats = func(_ labels.Labels, points []points.Point) {
		floats++
		require.Len(t, points, 64)
	}
	plan.visitSamples = func(labels.Labels, []sample) bool { typed++; return true }
	rows, err := reader.selectBlock(t.Context(), &reader.blocks[0], plan, &queryAccounting{})
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Equal(t, 2, floats)
	require.Zero(t, typed)
}
