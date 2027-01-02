//go:build linux || darwin

package prompart

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
)

func groupedImageSource(t *testing.T) string {
	t.Helper()
	var rows []testSeries
	for i := range 99 {
		ls := []prom.Label{{Name: prom.NameLabel, Value: "grouped"}, {Name: "instance", Value: fmt.Sprintf("%03d", i)}}
		if i == 38 {
			for j := range 66 {
				ls = append(ls, prom.Label{Name: fmt.Sprintf("wide_%03d", j), Value: "present"})
			}
		} else if i%7 == 0 {
			ls = append(ls, prom.Label{Name: "status", Value: "ok"})
		} else if i%11 == 0 {
			ls = append(ls, prom.Label{Name: "status", Value: ""})
		}
		rows = append(rows, testSeries{labels: ls, times: [][]int64{{0, 7}, {12, 19}}})
	}
	return writeSourceBlockID(t, ulid.ULID{15: 42}, blockBounds{0, 20}, rows, nil)
}

// spec: The grouped Prometheus sealed index represents a shared 68-row label tuple without per-row columns.
func TestPerfGroupedImageSelectParity(t *testing.T) {
	// The dense fixture was written from legacy source records, which fix its index digest.
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: groupedImageSource(t), Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: 256, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataLegacy,
	})
	if err != nil {
		t.Fatal(err)
	}
	inventory := report.Inventory
	denseImages, groupedImages := t.TempDir(), t.TempDir()
	densePath := installMappedImageFixture(t, denseImages, "GCPMAPS4-grouped")
	prepareS5TestImage(t, inventory, groupedImages)
	groupedPath := filepath.Join(groupedImages, filepath.Base(densePath))
	raw, err := os.ReadFile(groupedPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw[:len(indexImageMagic)]) != indexGroupedImageMagic {
		t.Fatalf("grouped fixture magic %q", raw[:len(indexImageMagic)])
	}

	dense := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: denseImages})
	grouped := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: groupedImages})
	packed := grouped.blocks[0].parts[0].mapped
	if dense.blocks[0].parts[0].mapped == nil || packed == nil || !packed.groupedTuples || packed.rowCount() != 99 {
		t.Fatal("dense and grouped readers did not map the same 99 rows")
	}
	if tuple := packed.groupedTuple(38); tuple.count != 68 || tuple.columns != nil {
		t.Fatal("wide tuple did not use a raw group")
	}
	if tuple := packed.groupedTuple(32 * 3); tuple.count != 2 {
		t.Fatal("final partial group has the wrong pair count")
	}
	for _, req := range []prom.SelectRequest{
		{Start: 0, End: 19},
		{Start: 8, End: 11},
		{Start: 12, End: 12, Matchers: []prom.Matcher{{Name: "status", Type: "!=", Value: "ok"}}},
		{Start: 0, End: 19, Matchers: []prom.Matcher{{Name: "status", Type: "=~", Value: "ok|"}}},
		{Start: 0, End: 19, Matchers: []prom.Matcher{{Name: "wide_065", Type: "=", Value: "present"}}},
	} {
		req.Tenant = testTenant
		for _, labelsOnly := range []bool{false, true} {
			req.LabelsOnly = labelsOnly
			if got, want := selectImageResponse(t, grouped, req), selectImageResponse(t, dense, req); !bytes.Equal(got, want) {
				t.Fatalf("select response differs for %+v", req)
			}
		}
		for _, label := range []string{"", "status", "wide_065"} {
			req.Label = label
			want, denseErr := dense.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
			got, groupedErr := grouped.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
			if denseErr != nil || groupedErr != nil || !slices.Equal(got, want) {
				t.Fatalf("discovery for %+v differs: dense %v, %v; grouped %v, %v", req, want, denseErr, got, groupedErr)
			}
		}
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 19}
	for _, limit := range []prom.QueryLimits{{MaxFetchedSeries: 1}, {MaxFetchedChunks: 1}, {MaxSamples: 1}} {
		_, want := dense.SelectWithLimits(t.Context(), req, limit)
		_, got := grouped.SelectWithLimits(t.Context(), req, limit)
		if want == nil || got == nil || got.Error() != want.Error() {
			t.Fatalf("limit %+v: dense %v; grouped %v", limit, want, got)
		}
	}

	want := selectImageResponse(t, dense, req)
	digest := v2part.Digest(raw[len(indexImageMagic) : indexImageHeader-sha256.Size])
	for _, tc := range []struct {
		name   string
		mutate func([][]byte)
	}{
		{"group end", func(s [][]byte) { imageOrder.PutUint32(s[imageTupleEnds], ^uint32(0)) }},
		{"packed pair count", func(s [][]byte) { s[imageTupleIDs][imageTupleGroupHeader] = 255 }},
		{"packed column width", func(s [][]byte) {
			s[imageTupleIDs][imageTupleGroupHeader+imageTupleGroupRows+6] = 25
		}},
		{"raw offset", func(s [][]byte) {
			firstEnd := imageOrder.Uint32(s[imageTupleEnds])
			imageOrder.PutUint32(s[imageTupleIDs][firstEnd+1:], 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Clone(raw)
			sections, err := parseIndexSections(bad, digest)
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(sections[:])
			replaceTestImage(t, groupedPath, rehashTestImage(bad))
			reader := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: groupedImages})
			if reader.blocks[0].parts[0].mapped != nil || !bytes.Equal(selectImageResponse(t, reader, req), want) {
				t.Fatal("invalid grouped image did not fall back to the decoded answer")
			}
		})
	}
}
