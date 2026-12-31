package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func importPinned(t *testing.T, source string) ImportedPart {
	t.Helper()
	part := filepath.Join(t.TempDir(), "part")
	report, err := ImportBlockWithFormat(t.Context(), source, testTenant, part, SourceDataLegacy)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := hex.DecodeString(report.Descriptor)
	if err != nil || len(digest) != sha256.Size {
		t.Fatalf("invalid descriptor digest %q", report.Descriptor)
	}
	return ImportedPart{Dir: part, Digest: v2part.Digest(digest)}
}

func TestSourceChunkPackedRoundTrip(t *testing.T) {
	points := make([]pointBits, 110)
	for i := range points {
		points[i] = pointBits{5 + int64(i)*1000, math.Float64bits(float64(i) / 10)}
	}
	meta := floatChunk(t, chunkenc.NewXORChunk(), points...)
	meta.Ref = 9
	src := sourceRun{ref: 7, chunks: []sourceChunk{{Meta: meta}}}
	for _, version := range []string{localSourceVersion, compactSourceVersion} {
		t.Run(version, func(t *testing.T) {
			desc := partDescriptor{Version: version, SourceBounds: sourceBounds{-5000, 120000}}
			var writer sourceChunkWriter
			encoded := writer.appendRun(nil, src, &desc)
			c := sourceCursor{b: encoded}
			for range 4 {
				c.u() // Series ref, tombstone count, chunk count, original chunk ref.
			}
			if version == compactSourceVersion {
				if start, width := c.u(), c.u(); start != 5005 || width != 109000 {
					t.Fatalf("compact bounds = (%d, %d)", start, width)
				}
			} else {
				c.i()
				c.i()
			}
			if got := c.take(1)[0]; got != byte(chunkenc.EncXOR)|packedSourceChunk {
				t.Fatalf("expected native scalar payload, got header %x", got)
			}
			var got sourceRun
			var reader sourceChunkReader
			if err := reader.readRunPlan(encoded, &desc, &got, true, nil); err != nil {
				t.Fatal(err)
			}
			if !equalSourceRun(src, got) {
				t.Fatal("packing changed the original chunk bytes or reference")
			}
			withDeletion := src
			withDeletion.deleted = tombstones.Intervals{{Mint: 3005, Maxt: 9005}}
			encoded = writer.appendRun(encoded[:0], withDeletion, &desc)
			var direct, original sampleDecoder
			plan := sourceChunkPlan{window: sourceWindow{start: 1005, end: 100005}}
			if err := reader.readRunPlan(encoded, &desc, &got, false, &plan); err != nil {
				t.Fatal(err)
			}
			want, err := original.decode(t.Context(), withDeletion)
			if err != nil {
				t.Fatal(err)
			}
			points, err := plan.decode(t.Context(), &reader, &direct, &got)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(points, want, func(a, b sample) bool {
				return a.Timestamp == b.Timestamp && a.StartTimestamp == b.StartTimestamp &&
					math.Float64bits(a.Value) == math.Float64bits(b.Value)
			}) || len(got.chunks) != 1 || got.chunks[0].Ref != meta.Ref {
				t.Fatal("direct packed decode changed source samples or chunk metadata")
			}
			if version == localSourceVersion {
				// A legacy packed chunk may only skip the second decode after
				// authenticating the bytes produced by exact XOR reconstruction.
				got.chunks[0].digest[0] ^= 1
				if points, err := plan.decode(t.Context(), &reader, &direct, &got); points != nil || err == nil || !strings.Contains(err.Error(), "digest mismatch") {
					t.Fatalf("direct decode with a corrupted legacy digest = %v, %v", points, err)
				}
			}
		})
	}
}

func TestSourceChunkCorruptionRejectedBeforeSelection(t *testing.T) {
	directory := writeSourceBlock(t, blockBounds{0, 9}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "counter"}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXOR2Chunk(), pointBits{1, 0}, pointBits{3, 1})},
		},
	}, nil)
	for _, tc := range []struct {
		name, diagnostic string
		mutate           func(data []byte, boundsOffset, digestOffset, payloadOffset int)
	}{
		{
			name: "payload bit flip", diagnostic: "digest mismatch",
			mutate: func(data []byte, _, _, payloadOffset int) { data[payloadOffset] ^= 1 },
		},
		{
			name: "wrong digest", diagnostic: "digest mismatch",
			mutate: func(data []byte, _, digestOffset, _ int) { data[digestOffset] ^= 1 },
		},
		{
			name: "chunk outside block", diagnostic: "bounds outside block",
			mutate: func(data []byte, boundsOffset, _, _ int) { data[boundsOffset] = 9 << 1 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := importPinned(t, directory)
			part := importPinned(t, directory)
			rewriteSourcePayload(t, &part, tc.mutate)
			// A corrupt part must fail even when the matcher excludes its
			// row, and after another part has already supplied samples.
			excluded := labels.MustNewMatcher(labels.MatchEqual, prom.NameLabel, "other")
			for _, matchers := range [][]*labels.Matcher{nil, {excluded}} {
				got, err := SelectImported(t.Context(), []ImportedPart{first, part}, testTenant, 0, 8, matchers...)
				if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || got != nil {
					t.Fatalf("select = %+v, %v, want no values and %q", got, err, tc.diagnostic)
				}
			}
		})
	}
}

func TestCompactDataFrameCorruptionAfterOpen(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataCompact,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := openTestReader(t, report.Inventory, ReaderOptions{})
	cached := openTestReader(t, report.Inventory, ReaderOptions{BlocksCacheBytes: dataBlockSize + cacheEntryOverhead})
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
	want := selectImageResponse(t, reader, req)
	if got := selectImageResponse(t, cached, req); !bytes.Equal(got, want) {
		t.Fatal("cold cached Select differs from the uncached response")
	}
	manifest := readBatchFixture(t, report.Inventory)
	path := filepath.Join(report.Inventory, manifest.Parts[0].name(), dataName)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Rewrite the frame with a valid Zstandard checksum and the same length.
	// The pinned frame digest must still reject the changed bytes.
	input, err := newPartFrameReader(bytes.NewReader(original[len(compressedMagic):]))
	if err != nil {
		t.Fatal(err)
	}
	defer input.dec.Close()
	if err := input.nextFrame(); err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	encoded.WriteString(compressedMagic)
	writer, err := newPartFrameWriter(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.enc.Close()
	raw := input.raw
	raw[len(raw)-1] ^= 1
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.flush(); err != nil {
		t.Fatal(err)
	}
	if encoded.Len() != len(original) {
		t.Fatal("fixture changed the stored frame length")
	}
	if err := os.WriteFile(path, encoded.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	checkCorruption := func(r *Reader) {
		t.Helper()
		if got, err := r.Select(t.Context(), req); got != nil || err == nil || !strings.Contains(err.Error(), "frame digest mismatch") {
			t.Fatalf("select = %+v, %v, want frame digest mismatch", got, err)
		}
	}
	checkCorruption(reader)
	if got := selectImageResponse(t, cached, req); !bytes.Equal(got, want) {
		t.Fatal("warm Select did not reuse the original verified bytes")
	}
	cache := &cached.caches.blocks
	cache.put(blockKey{frame: 1}, make([]byte, dataBlockSize), dataBlockSize)
	checkCorruption(cached)
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	if got := selectImageResponse(t, cached, req); !bytes.Equal(got, want) {
		t.Fatal("Select did not retry the frame after a failed verification")
	}
}

func TestSourceReadbackRejectsReplacedRef(t *testing.T) {
	dir := writeSourceBlock(t, blockBounds{0, 9}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "counter"}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXOR2Chunk(), pointBits{1, 0}, pointBits{3, 1})},
		},
	}, nil)
	part := importPinned(t, dir)
	rewriteSourcePayload(t, &part, func(data []byte, boundsOffset, _, _ int) {
		data[boundsOffset-1] ^= 1 // The first chunk reference fits in one byte.
	})
	root, err := os.OpenRoot(part.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	p, err := openPart(root, part.Digest)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	src, _, _, err := readSourceBlock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer src.close()
	if _, err := verifyPart(t.Context(), p, src); err == nil || !strings.Contains(err.Error(), "provenance differs") {
		t.Fatalf("readback = %v, want provenance mismatch", err)
	}
}

// Re-seal the outer file and descriptor checksums to reach the original
// chunk validation. The fixture has one row, one short raw XOR2 chunk.
func rewriteSourcePayload(t *testing.T, part *ImportedPart, mutate func([]byte, int, int, int)) {
	t.Helper()
	root, err := os.OpenRoot(part.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	p, err := openPart(root, part.Digest)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(p.data)
	if err = errors.Join(err, p.close()); err != nil {
		t.Fatal(err)
	}
	c := sourceCursor{b: raw}
	for range 4 {
		c.u()
	}
	boundsOffset := len(raw) - len(c.b)
	c.i()
	c.i()
	if len(c.b) == 0 || c.take(1)[0] != byte(chunkenc.EncXOR2) {
		t.Fatal("expected raw XOR2 payload")
	}
	payloadSize := c.u()
	digestOffset := len(raw) - len(c.b)
	payloadOffset := digestOffset + sha256.Size
	if c.err != nil || payloadOffset+int(payloadSize) != len(raw) {
		t.Fatal("invalid source test payload")
	}
	mutate(raw, boundsOffset, digestOffset, payloadOffset)
	var encoded bytes.Buffer
	encoded.WriteString(compressedMagic)
	w, err := newPartFrameWriter(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer w.enc.Close()
	if _, err := w.Write([]byte(sourceDataMagic)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	d := p.desc
	d.Files[0] = blob{Name: dataName, Bytes: uint64(encoded.Len()), SHA256: sha256.Sum256(encoded.Bytes())}
	descriptor, err := d.seal()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(part.Dir, dataName), encoded.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(part.Dir, descriptorName), descriptor, 0600); err != nil {
		t.Fatal(err)
	}
	part.Digest = sha256.Sum256(descriptor)
}

func TestSourceRowKeyIsExactAcrossParts(t *testing.T) {
	a := []prom.Label{{Name: "a", Value: "b:c"}, {Name: "d", Value: ""}}
	b := []prom.Label{{Name: "a", Value: "b:c"}}
	c := []prom.Label{{Name: "a:b", Value: "c"}, {Name: "d", Value: ""}}
	key := appendSourceRowKey(nil, a)
	if !slices.Equal(key, appendSourceRowKey(nil, slices.Clone(a))) ||
		bytes.Equal(key, appendSourceRowKey(nil, b)) || bytes.Equal(key, appendSourceRowKey(nil, c)) {
		t.Fatal("canonical row keys must preserve exact label tuples")
	}
}

func TestSourceChunkBoundsOutsideBlockRejected(t *testing.T) {
	dir := writeSourceBlock(t, blockBounds{0, 10}, []testSeries{
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "counter"}}, chunks: []chunks.Meta{
			floatChunk(t, chunkenc.NewXORChunk(), pointBits{1, 0}, pointBits{10, 0}),
		}},
	}, nil)
	parent := t.TempDir()
	_, err := ImportBlock(t.Context(), dir, testTenant, filepath.Join(parent, "part"))
	if err == nil || !strings.Contains(err.Error(), "outside block") {
		t.Fatalf("import = %v, want out-of-block chunk", err)
	}
	requireEmptyDir(t, parent)
}

func TestPackedSourceSelectMatchesOriginalAcrossFrames(t *testing.T) {
	makeChunk := func(start int64, count int, ref chunks.ChunkRef) sourceChunk {
		values := make([]pointBits, count)
		for i := range values {
			v := math.Float64bits(15.25)
			switch i {
			case 7:
				v = 0x7ff8000000000042
			case 129:
				v = 0x7ff0000000000002 // Prometheus stale NaN.
			case 130:
				v = 1 << 63 // Negative zero.
			}
			values[i] = pointBits{start + int64(i)*1000, v}
		}
		meta := floatChunk(t, chunkenc.NewXORChunk(), values...)
		meta.Ref = ref
		return sourceChunk{Meta: meta}
	}
	original := sourceRun{ref: 8, chunks: []sourceChunk{makeChunk(5, 147, 90), makeChunk(200005, 75, 120)}}
	window := sourceWindow{start: 2011, end: 220288}
	for _, version := range []string{localSourceVersion, compactSourceVersion} {
		t.Run(version, func(t *testing.T) {
			desc := partDescriptor{Version: version, SourceBounds: sourceBounds{0, 300000}}
			var writer sourceChunkWriter
			encoded := writer.appendRun(nil, original, &desc)
			var reader sourceChunkReader
			var loaded sourceRun
			plan := sourceChunkPlan{window: window}
			if err := reader.readRunPlan(encoded, &desc, &loaded, false, &plan); err != nil {
				t.Fatal(err)
			}
			if len(plan.chunks) != 2 {
				t.Fatalf("got %d planned chunks, want two", len(plan.chunks))
			}
			var wantDecoder, gotDecoder sampleDecoder
			// Exercise decoder parity independently of the writer's choice
			// to keep XOR when packing would make the chunk larger.
			for i, chunk := range original.chunks {
				points, err := wantDecoder.decode(t.Context(), sourceRun{chunks: []sourceChunk{chunk}})
				if err != nil {
					t.Fatal(err)
				}
				payload, err := appendSeriesRun(nil, points)
				if err != nil {
					t.Fatal(err)
				}
				plan.chunks[i].payload, plan.chunks[i].packedCount = payload, len(points)
			}
			want, err := wantDecoder.decode(t.Context(), original)
			if err != nil {
				t.Fatal(err)
			}
			got, err := plan.decode(t.Context(), &reader, &gotDecoder, &loaded)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(got, want, func(a, b sample) bool {
				return a.Timestamp == b.Timestamp && a.StartTimestamp == b.StartTimestamp &&
					math.Float64bits(a.Value) == math.Float64bits(b.Value) && a.Histogram == nil && b.Histogram == nil
			}) {
				t.Fatalf("packed samples differ from original XOR: %d versus %d", len(got), len(want))
			}
			for i, chunk := range loaded.chunks {
				before := original.chunks[i]
				if chunk.Ref != before.Ref || chunk.MinTime != before.MinTime || chunk.MaxTime != before.MaxTime {
					t.Fatalf("source chunk %d boundaries changed", i)
				}
			}
			plan.chunks[1].payload = []byte{255, 1, 0}
			if got, err := plan.decode(t.Context(), &reader, &gotDecoder, &loaded); got != nil ||
				err == nil || err.Error() != "source chunk 120: unsupported sample frame kind" {
				t.Fatalf("damaged continuation returned %d samples, %v", len(got), err)
			}
		})
	}
}
