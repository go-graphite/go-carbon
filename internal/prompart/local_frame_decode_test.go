package prompart

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestLocalWideFrameCursorMatchesSerial(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	const frames = 12
	raw := make([]byte, frames*dataBlockSize-19)
	for i := range raw {
		raw[i] = byte(i/dataBlockSize + i%251)
	}
	file, err := os.Create(filepath.Join(t.TempDir(), "data.part"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	if _, err := file.WriteString(compressedMagic); err != nil {
		t.Fatal(err)
	}
	writer, err := newPartFrameWriter(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.enc.Close() })
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.flush(); err != nil {
		t.Fatal(err)
	}
	stored, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	p := sealedPart{data: file, desc: partDescriptor{
		Version: compactSourceVersion, DataRawBytes: uint64(len(raw)),
	}}
	p.desc.Files[0].Bytes = uint64(len(stored))
	p.desc.Files[0].SHA256 = sha256.Sum256(stored)
	if err := p.verifyDataFrames(t.Context()); err != nil {
		t.Fatal(err)
	}

	newCursor := func() *partFrameCursor {
		cache := &decodedFrameCache{byteCache: byteCache[blockKey, []byte]{budget: 2 << 20}}
		return &partFrameCursor{ctx: t.Context(), part: &p, cache: cache}
	}
	// The rows have gaps within frames, and the final row crosses frames.
	// Every frame in the look-ahead is covered by at least one requested row.
	input := make([]selectSourceRow, 0, frames-1)
	for i := range frames - 2 {
		input = append(input, selectSourceRow{run: run{Offset: uint64(i*dataBlockSize + 10), Bytes: 19}})
	}
	input = append(input, selectSourceRow{run: run{Offset: (frames-2)*dataBlockSize + 10, Bytes: 2*dataBlockSize - 29}})
	check := func(t *testing.T, failAt int) {
		t.Helper()
		serial, split := newCursor(), newCursor()
		// The small cache fills before the crossing and corrupt rows.
		// The serial reader keeps the old verified fill path.
		split.cache.budget = 3 * (dataBlockSize + cacheEntryOverhead)
		split.admission = &frameAdmission{}
		defer serial.close()
		defer split.close()
		var serialScratch, splitScratch []byte
		for i, row := range input {
			split.localRows = input[i+1:]
			want, wantErr := serial.runBytes(row.run, &serialScratch)
			got, gotErr := split.runBytes(row.run, &splitScratch)
			if fmt.Sprint(wantErr) != fmt.Sprint(gotErr) || !bytes.Equal(got, want) {
				t.Fatalf("row %d: split returned %d bytes, %v, serial returned %d, %v", i, len(got), gotErr, len(want), wantErr)
			}
			if i == 0 {
				batch := split.localDecode
				if batch == nil || batch.first != frames/2 {
					t.Fatalf("wide read did not split at frame %d", frames/2)
				}
				<-batch.done
				if failAt < 0 && !bytes.Equal(batch.raw[0], raw[frames/2*dataBlockSize:(frames/2+1)*dataBlockSize]) {
					t.Fatal("spare decoder did not produce the verified frame")
				}
				if _, ok := split.cache.get(blockKey{p.desc.Files[0].SHA256, batch.first}); ok {
					t.Fatal("speculatively decoded frame was published before use")
				}
			}
			if i == failAt {
				if gotErr == nil || !strings.Contains(gotErr.Error(), "frame digest mismatch") {
					t.Fatalf("row %d did not return the frame digest error: %v", i, gotErr)
				}
				return
			}
			if gotErr != nil || len(got) != cap(got) || !bytes.Equal(got, raw[row.run.Offset:row.run.Offset+row.run.Bytes]) {
				t.Fatalf("row %d: invalid frame slice %d/%d: %v", i, len(got), cap(got), gotErr)
			}
		}
		if failAt >= 0 {
			t.Fatalf("never reached corrupt row %d", failAt)
		}
	}
	t.Run("intact", func(t *testing.T) { check(t, -1) })
	t.Run("late corruption", func(t *testing.T) {
		// Pin the old digest while giving the verified decoder a different
		// payload. The earlier rows must still succeed in both modes.
		const damaged = 8
		at := p.frames[damaged] + 8
		if _, err := file.WriteAt([]byte{stored[at] ^ 1}, at); err != nil {
			t.Fatal(err)
		}
		check(t, damaged)
	})
}

func TestLocalWideSelectMatchesSerialBitsAndLimits(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	// Keep two clipped chunks per row and enough entropy to span the
	// local decode threshold within the first batch.
	const count, pointsPerChunk = selectBatchRows + 17, 36
	random := rand.New(rand.NewPCG(4, 8))
	series := make([]testSeries, 0, count)
	for i := range count {
		row := testSeries{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "metric"}, {Name: "row", Value: fmt.Sprintf("%04d", i)}}}
		for _, start := range []int64{0, 1000} {
			values := make([]pointBits, pointsPerChunk)
			for j := range values {
				values[j] = pointBits{start + int64(j*3), random.Uint64()}
			}
			values[3].Bits = 0x7ff0000000000002
			values[8].Bits = 0x7ff8000000000042
			values[12].Bits = 1 << 63
			row.chunks = append(row.chunks, floatChunk(t, chunkenc.NewXORChunk(), values...))
		}
		series = append(series, row)
	}
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: writeSourceBlock(t, blockBounds{0, 1400}, series, nil), Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataCompact,
	})
	if err != nil {
		t.Fatal(err)
	}
	serial := openTestReader(t, report.Inventory, ReaderOptions{})
	split := openTestReader(t, report.Inventory, ReaderOptions{BlocksCacheBytes: 2 << 20})
	split.workers.max = 4
	last := split.blocks[0].parts[0].runs[selectBatchRows-1]
	if frames := (last.Offset+last.Bytes-1)/dataBlockSize + 1; frames <= minLocalDecodeFrames {
		t.Fatalf("first batch spans %d frames, want more than %d", frames, minLocalDecodeFrames)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 6, End: 1090}
	want := selectImageResponse(t, serial, req)
	for _, name := range []string{"cold", "warm"} {
		t.Run(name, func(t *testing.T) {
			if got := selectImageResponse(t, split, req); !bytes.Equal(got, want) {
				t.Fatal("decoded timestamps, float bits or source chunks changed")
			}
		})
	}
	limits := promwire.QueryLimits{MaxFetchedChunks: 2*selectBatchRows + 1}
	for _, reader := range []*Reader{serial, split} {
		rows, err := reader.SelectWithLimits(t.Context(), req, limits)
		var limit *promwire.QueryLimitError
		if rows != nil || !errors.As(err, &limit) || limit.Reason != promwire.FetchedChunksLimit {
			t.Fatalf("chunk budget returned %d rows, %v", len(rows), err)
		}
	}
}
