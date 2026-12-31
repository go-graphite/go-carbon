//go:build linux || darwin

package prompart

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
)

func prepareS5TestImage(t *testing.T, inventory, images string) {
	t.Helper()
	root, err := os.OpenRoot(inventory)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	output, err := os.OpenRoot(images)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	m := readBatchFixture(t, inventory)
	entry := m.Parts[0]
	digest, err := entry.digest()
	if err != nil {
		t.Fatal(err)
	}
	part, err := openSealedPart(t.Context(), root, m, entry, true, localIndexCache{})
	if err != nil {
		t.Fatal(err)
	}
	defer part.data.Close()
	if err := writeIndexImage(t.Context(), output, digest, &part, false); err != nil {
		t.Fatal(err)
	}
}

func TestPackedImageSelectParity(t *testing.T) {
	t.Parallel()
	const day = -2000
	cross := int64(day + imageRunWindowMS)
	var manyChunks [][]int64
	for j := range 40 {
		begin := int64(10000 + j*10)
		manyChunks = append(manyChunks, []int64{begin, begin + 2})
	}
	var rows []testSeries
	for i := range 99 {
		times := [][]int64{{-2, 2}, {7, 11}} // A whole source chunk across midnight and a time gap.
		switch i {
		case 0:
			times = [][]int64{{-2, 2}}
		case 32:
			times = [][]int64{{cross - 1, cross + 1}}
		case 63:
			times = manyChunks
		case 64:
			times = [][]int64{{cross + 2, cross + 7}, {cross + 11, cross + 15}}
		}
		rows = append(rows, testSeries{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "packed"}, {Name: "instance", Value: fmt.Sprintf("%03d", i)}},
			times:  times,
		})
	}
	source := writeSourceBlock(t, blockBounds{day, day + imageDayMS}, rows, nil)
	for _, format := range []SourceDataFormat{SourceDataLegacy, SourceDataCompact} {
		t.Run(fmt.Sprintf("format-%d", format), func(t *testing.T) {
			report, err := ImportBatch(t.Context(), BatchImportOptions{
				Source: source, Root: t.TempDir(), Tenant: testTenant,
				BatchSeries: 256, PartBytes: DefaultPartBytes, SourceDataFormat: format,
			})
			if err != nil {
				t.Fatal(err)
			}
			oldImages, newImages := t.TempDir(), t.TempDir()
			prepareS5TestImage(t, report.Inventory, oldImages)
			prepareTestImages(t, report.Inventory, newImages, 1)
			old := openTestReader(t, report.Inventory, ReaderOptions{MmapIndexDir: oldImages})
			candidate := openTestReader(t, report.Inventory, ReaderOptions{MmapIndexDir: newImages})
			a, b := old.blocks[0].parts[0].mapped, candidate.blocks[0].parts[0].mapped
			if a == nil || b == nil || !a.groupedTuples || a.packedRuns.count != 0 || b.packedRuns.count != len(rows) {
				t.Fatal("expected the S5 control and the S6 candidate to map every row")
			}
			first, _, firstDense := b.packedChunks.record(1)
			shared, _, sharedDense := b.packedChunks.record(65)
			long, _, longDense := b.packedChunks.record(63)
			if firstDense || sharedDense || len(first) == 0 || len(shared) == 0 || &first[0] != &shared[0] ||
				!longDense || len(long) != len(manyChunks)*imageDenseChunkSize {
				t.Fatal("expected a shared literal across restarts and a dense long record")
			}
			for i := range rows {
				if got, want := b.runAt(i), a.runAt(i); got != want {
					t.Fatalf("row %d: run %+v, want %+v", i, got, want)
				}
			}
			for _, window := range []sourceWindow{
				{day, day + imageDayMS - 1}, {-1, 1}, {2, 2}, {3, 6}, {7, 7}, {11, 12},
				{cross - 1, cross}, {cross + 7, cross + 7}, {cross + 8, cross + 10},
				{10391, 10393}, {10393, 10399},
			} {
				req := prom.SelectRequest{Tenant: testTenant, Start: window.start, End: window.end}
				for _, labelsOnly := range []bool{false, true} {
					req.LabelsOnly = labelsOnly
					if got, want := selectImageResponse(t, candidate, req), selectImageResponse(t, old, req); !bytes.Equal(got, want) {
						t.Fatalf("response differs for %+v", req)
					}
				}
			}
			for _, window := range []sourceWindow{{-1, 10391}, {7, 7}} {
				req := prom.SelectRequest{Tenant: testTenant, Start: window.start, End: window.end}
				for _, limit := range []prom.QueryLimits{{MaxFetchedSeries: 1}, {MaxFetchedChunks: 1}, {MaxSamples: 1}} {
					_, want := old.SelectWithLimits(t.Context(), req, limit)
					_, got := candidate.SelectWithLimits(t.Context(), req, limit)
					if want == nil || got == nil || got.Error() != want.Error() {
						t.Fatalf("window %+v limit %+v: S5 %v, S6 %v", window, limit, want, got)
					}
				}
			}
			if format == SourceDataLegacy {
				checkPackedImageFallback(t, report.Inventory, newImages, old)
			}
		})
	}
}

func checkPackedImageFallback(t *testing.T, inventory, images string, old *Reader) {
	t.Helper()
	entry := readBatchFixture(t, inventory).Parts[0]
	digest, err := entry.digest()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(images, indexImageName(digest))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -2, End: 11}
	want := selectImageResponse(t, old, req)
	t.Run("chunk continuation bit", func(t *testing.T) {
		continued := bytes.Clone(raw)
		sections, err := parseIndexSections(continued, digest)
		if err != nil {
			t.Fatal(err)
		}
		// The first literal is the chunk crossing midnight. Mark its
		// continuation as R12 would when storing the next day segment.
		sections[imageChunkBounds][0] |= 1
		replaceTestImage(t, path, rehashTestImage(continued))
		reader := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: images})
		if reader.blocks[0].parts[0].mapped == nil || !bytes.Equal(selectImageResponse(t, reader, req), want) {
			t.Fatal("the continuation bit affected overlap or sample selection")
		}
	})
	for _, tc := range []struct {
		name   string
		mutate func([imageSections][]byte)
	}{
		{"run width", func(s [imageSections][]byte) { s[imageRuns][12] = 0 }},
		{"run group offset", func(s [imageSections][]byte) { s[imageRuns][8] = 1 }},
		{"chunk restart", func(s [imageSections][]byte) { s[imageChunkEnds][0] = 1 }},
		{"overlapping bitmaps", func(s [imageSections][]byte) { s[imageChunkEnds][12] |= s[imageChunkEnds][8] }},
		{"invalid varint", func(s [imageSections][]byte) { s[imageChunkBounds][0] = 0x7f }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Clone(raw)
			digest := v2part.Digest(bad[len(indexImageMagic) : indexImageHeader-sha256.Size])
			sections, err := parseIndexSections(bad, digest)
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(sections)
			replaceTestImage(t, path, rehashTestImage(bad))
			reader := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: images})
			if reader.blocks[0].parts[0].mapped != nil || !bytes.Equal(selectImageResponse(t, reader, req), want) {
				t.Fatal("invalid packed image did not fall back to the decoded answer")
			}
		})
	}
}
