package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestPredecessorPartReadback(t *testing.T) {
	// Each part was sealed by the corresponding released writer.
	oracle := readTSDBOracle(t, importFixture(t))
	for _, tc := range []struct {
		dir, version string
	}{
		{dir: "g06", version: localFloatVersion},
		{dir: "g07", version: localNativeVersion},
	} {
		t.Run(tc.dir, func(t *testing.T) {
			dir := filepath.Join("testdata", tc.dir)
			digest := sha256.Sum256(mustRead(t, filepath.Join(dir, descriptorName)))
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			p, err := openPart(root, digest)
			if err != nil {
				t.Fatal(err)
			}
			defer p.close()
			if p.desc.Version != tc.version {
				t.Fatalf("wrong predecessor version: %+v", p.desc)
			}
			checkOracle(t, p, oracle)
		})
	}
}

func TestPartVersionSelectsReader(t *testing.T) {
	legacy := filepath.Join("testdata", "g06")
	original := mustRead(t, filepath.Join(legacy, descriptorName))
	d, err := readPartDescriptor(bytes.NewReader(original), sha256.Sum256(original))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, name := range []string{dataName, indexName} {
		if err := os.WriteFile(filepath.Join(dir, name), mustRead(t, filepath.Join(legacy, name)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	d.DataRawBytes = d.Files[0].Bytes
	for _, version := range []string{localNativeVersion, "unknown"} {
		d.Version = version
		b, err := d.seal()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, descriptorName), b, 0600); err != nil {
			t.Fatal(err)
		}
		if p, err := openPart(root, sha256.Sum256(b)); err == nil {
			p.close()
			t.Fatalf("accepted fixed-width bytes with descriptor version %q", version)
		}
	}
}

func TestImportNativeHistogramChunks(t *testing.T) {
	integer := &histogram.Histogram{
		CounterResetHint: histogram.CounterReset, Schema: 1, ZeroThreshold: 0.001, ZeroCount: 3, Count: 13, Sum: 8.5,
		NegativeSpans: []histogram.Span{{Offset: -2, Length: 2}}, NegativeBuckets: []int64{3, -2},
		PositiveSpans: []histogram.Span{{Offset: 1, Length: 2}, {Offset: 2, Length: 1}}, PositiveBuckets: []int64{1, 2, -1},
	}
	custom := &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType, Schema: histogram.CustomBucketsSchema, Count: 4.5,
		Sum: math.Float64frombits(0x7ff800000000003a), PositiveSpans: []histogram.Span{{Offset: 0, Length: 3}},
		CustomValues: []float64{-0.5, 1.25}, PositiveBuckets: []float64{1.25, 0.5, 2.75},
	}
	metas := []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), pointBits{0, 1 << 63})}
	want := []sample{{Timestamp: 0, Value: math.Copysign(0, -1)}}
	for i, enc := range []chunkenc.Encoding{chunkenc.EncHistogram, chunkenc.EncHistogramST, chunkenc.EncFloatHistogram, chunkenc.EncFloatHistogramST} {
		c, err := chunkenc.NewEmptyChunk(enc)
		if err != nil {
			t.Fatal(err)
		}
		app, err := c.Appender()
		if err != nil {
			t.Fatal(err)
		}
		ts := int64(i + 1)
		isFloat := enc == chunkenc.EncFloatHistogram || enc == chunkenc.EncFloatHistogramST
		if isFloat {
			h := custom
			if enc == chunkenc.EncFloatHistogramST {
				h = &histogram.FloatHistogram{Sum: math.Float64frombits(value.StaleNaN)}
			}
			_, _, _, err = app.AppendFloatHistogram(nil, 0, ts, h, true)
		} else {
			_, _, _, err = app.AppendHistogram(nil, 0, ts, integer, true)
		}
		if err != nil {
			t.Fatal(err)
		}
		// Independently call the TSDB decoder to get the authoritative fields,
		// including the reset hint TSDB assigns to the first point in a chunk.
		it := c.Iterator(nil)
		var h histogramwire.Histogram
		switch typ := it.Next(); typ {
		case chunkenc.ValHistogram:
			h.Timestamp, h.Int = it.AtHistogram(nil)
		case chunkenc.ValFloatHistogram:
			h.Timestamp, h.Float = it.AtFloatHistogram(nil)
		default:
			t.Fatalf("unexpected TSDB sample type %v", typ)
		}
		want = append(want, sample{Timestamp: ts, Histogram: &h})
		metas = append(metas, chunks.Meta{Chunk: c, MinTime: ts, MaxTime: ts})
	}
	labels := []prom.Label{{Name: prom.NameLabel, Value: "request_duration_seconds"}}
	dir := writeSourceBlock(t, blockBounds{0, 10}, []testSeries{{labels: labels, chunks: metas}}, nil)
	part := filepath.Join(t.TempDir(), "part")
	report, err := ImportBlock(t.Context(), dir, testTenant, part)
	if err != nil {
		t.Fatal(err)
	}
	if report.Series != 1 || report.VerifiedSeries != 1 || report.Samples != uint64(len(want)) ||
		report.VerifiedSamples != report.Samples || report.Stale != 1 || report.VerifiedStale != 1 {
		t.Fatalf("unexpected import report: %+v", report)
	}
	root, err := os.OpenRoot(part)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	digest := sha256.Sum256(mustRead(t, filepath.Join(part, descriptorName)))
	p, err := openPart(root, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	r, err := p.next(labels)
	if err != nil {
		t.Fatal(err)
	}
	var sealed sourceRun
	if err := p.readSourceRun(r, &sealed); err != nil {
		t.Fatal(err)
	}
	var decoder sampleDecoder
	got, err := decoder.decode(t.Context(), sealed)
	if err != nil {
		t.Fatal(err)
	}
	for i := range want {
		if got[i].Timestamp != want[i].Timestamp || !equalSampleValue(got[i], want[i]) {
			t.Fatalf("sample %d changed on readback", i)
		}
	}
	if err := p.finish(); err != nil {
		t.Fatal(err)
	}
}

func TestPartFrameCorruption(t *testing.T) {
	var encoded bytes.Buffer
	w, err := newPartFrameWriter(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer w.enc.Close()
	raw := bytes.Repeat([]byte("known input"), 3000)
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	firstEnd := 8 + int(binary.LittleEndian.Uint32(encoded.Bytes()))
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"checksum bit", func(b []byte) []byte { b[firstEnd-1] ^= 1; return b }},
		{"short payload", func(b []byte) []byte { return b[:firstEnd-1] }},
		{"short header", func(b []byte) []byte { return b[:7] }},
		{"wrong raw length", func(b []byte) []byte { binary.LittleEndian.PutUint32(b[4:8], dataBlockSize-1); return b }},
		{"wrong stored length", func(b []byte) []byte { binary.LittleEndian.PutUint32(b[:4], maxStoredBlockSize+1); return b }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := tc.mutate(bytes.Clone(encoded.Bytes()))
			r, err := newPartFrameReader(bytes.NewReader(bad))
			if err != nil {
				t.Fatal(err)
			}
			defer r.dec.Close()
			var dst [16]byte
			if n, err := r.Read(dst[:]); n != 0 || err == nil {
				t.Fatalf("corrupt frame returned %d bytes with error %v", n, err)
			}
		})
	}
}

func TestNativeRunRejectsMalformedFrames(t *testing.T) {
	one, err := appendSeriesRun(nil, []sample{{Timestamp: 1, Value: 1}})
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{
		{floatFrame}, {floatFrame, 0}, {floatFrame, 3, 1}, {99, 1, 0}, {histogramFrame, 1, 0},
		one[:len(one)-1], append(bytes.Clone(one), one...),
	} {
		if got, err := decodeNativeRun(b, 1, nil); got != nil || err == nil {
			t.Fatalf("malformed run %x returned %v, %v", b, got, err)
		}
	}
}

func TestVerifiedLocalFrameOwnsDecodedBytes(t *testing.T) {
	var encoded bytes.Buffer
	w, err := newPartFrameWriter(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer w.enc.Close()
	full := bytes.Repeat([]byte{1, 2, 3, 4}, dataBlockSize/4)
	tail := bytes.Repeat([]byte{4, 3, 2, 1}, 19)
	for _, raw := range [][]byte{full, tail} {
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	data := encoded.Bytes()
	firstEnd := 8 + int(binary.LittleEndian.Uint32(data))
	r, err := newPartFrameReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.dec.Close()
	input := bytes.NewReader(data)
	fullDigest := sha256.Sum256(data[8:firstEnd])
	r.digest = &fullDigest
	a, err := r.decodeVerifiedLocalFrame(input, 0, int64(firstEnd), uint32(len(full)), true)
	if err != nil || len(a) != cap(a) {
		t.Fatalf("full frame: length=%d capacity=%d error=%v", len(a), cap(a), err)
	}
	tailDigest := sha256.Sum256(data[firstEnd+8:])
	r.digest = &tailDigest
	b, err := r.decodeVerifiedLocalFrame(input, int64(firstEnd), int64(len(data)), uint32(len(tail)), true)
	if err != nil || len(b) != cap(b) || !bytes.Equal(b, tail) || !bytes.Equal(a, full) {
		t.Fatalf("second decode changed cache-owned bytes, error %v", err)
	}

	// Reuse the same decoder after a partial frame on the uncached path.
	r.digest = nil
	r.r = bytes.NewReader(data[firstEnd:])
	if err := r.nextFrame(); err != nil || !bytes.Equal(r.raw, tail) {
		t.Fatalf("uncached tail: %v", err)
	}
	r.r = bytes.NewReader(data[:firstEnd])
	if err := r.nextFrame(); err != nil || !bytes.Equal(r.raw, a) {
		t.Fatalf("uncached full frame: %v", err)
	}
}
