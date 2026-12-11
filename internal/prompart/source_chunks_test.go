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

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func importPinned(t *testing.T, source string) ImportedPart {
	t.Helper()
	part := filepath.Join(t.TempDir(), "part")
	report, err := ImportBlock(t.Context(), source, testTenant, part)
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
	sum := sourceChunkDigest(meta.Chunk.Encoding(), meta.Chunk.Bytes())
	src := sourceRun{ref: 7, chunks: []sourceChunk{{Meta: meta, digest: sum}}}
	var writer sourceChunkWriter
	encoded := writer.appendRun(nil, src)
	c := sourceCursor{b: encoded}
	for range 4 {
		c.u() // Series ref, tombstone count, chunk count, original chunk ref.
	}
	c.i()
	c.i()
	if got := c.take(1)[0]; got != byte(chunkenc.EncXOR)|packedSourceChunk {
		t.Fatalf("expected native scalar payload, got header %x", got)
	}
	var got sourceRun
	var reader sourceChunkReader
	if err := reader.decodeRun(encoded, blockBounds{0, 120000}, &got); err != nil {
		t.Fatal(err)
	}
	if !equalSourceRun(src, got) || !bytes.Equal(meta.Chunk.Bytes(), got.chunks[0].Chunk.Bytes()) {
		t.Fatal("packing changed the original chunk bytes or reference")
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
