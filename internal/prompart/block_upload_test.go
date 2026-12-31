package prompart

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestUploadedBlockPublicationAndIntakeSeal(t *testing.T) {
	root := t.TempDir()
	src := writeSourceBlock(t, blockBounds{100, 200}, []testSeries{
		{labels: []prom.Label{{Name: "__name__", Value: "uploaded"}}, times: [][]int64{{110, 125}}},
	}, nil)
	id := filepath.Base(src)
	pending := filepath.Join(root, "prometheus", "backfill", uploadTenantKey(testTenant), ".pending-"+id)
	if _, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: pending, Tenant: testTenant, BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes,
	}); err != nil {
		t.Fatal(err)
	}
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = reader.Close() })
	uploads, err := OpenUploadedBlocks(t.Context(), root, reader, false)
	if err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 100, End: 199}
	check := func(r *Reader, series, samples int) {
		t.Helper()
		rows, err := r.Select(t.Context(), req)
		if err != nil || len(rows) != series {
			t.Fatalf("Select returned %+v (%v), want %d series", rows, err, series)
		}
		count := 0
		for _, row := range rows {
			count += len(row.Samples)
		}
		if count != samples {
			t.Fatalf("Select returned %d samples, want %d", count, samples)
		}
	}
	check(reader, 0, 0)
	if uploads.Published(testTenant, id) {
		t.Fatal("staged manifest reported as published")
	}

	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		testTenant: {{Name: string(prom.AppendValidatedName(nil, testTenant, "live", nil)), Data: []points.Point{{Timestamp: 120, Value: 7}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	reader.AppendFloatHead(head)
	if err := uploads.Publish(t.Context(), testTenant, src); err != nil {
		t.Fatal(err)
	}
	if !uploads.Published(testTenant, id) || uploads.Published("other", id) {
		t.Fatal("publication receipt ignored tenant identity")
	}
	check(reader, 2, 3)
	checkProbe := func(r *Reader) {
		t.Helper()
		name := prom.Name(testTenant, []prom.Label{{Name: prom.NameLabel, Value: "uploaded"}})
		var scratch FloatProbeScratch
		times := []int64{110, 125, 150}
		want, err := r.ProbeFloatSamples(t.Context(), testTenant, name, times, false, &scratch)
		if err != nil || len(want) != 3 || !want[0].Present || !want[1].Present || want[2].Present {
			t.Fatalf("full probe: %+v, %v", want, err)
		}
		expected := [3]FloatProbeHit(want)
		got, err := r.ProbeFloatSamples(t.Context(), testTenant, name, times, true, &scratch)
		if err != nil || len(got) != 3 || [3]FloatProbeHit(got) != expected {
			t.Fatalf("probe above intake: %+v, %v; want %+v", got, err, expected)
		}
	}
	checkProbe(reader)

	nativeDir := filepath.Join(t.TempDir(), "seal")
	ownerID := v2part.PartID{1}
	seal, err := PublishFloatSeal(t.Context(), nativeDir, ownerID, 1, 1, head, false)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(seal, 0)
	check(reader, 2, 3)

	reopened := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = reopened.Close() })
	rebuilt, err := OpenFloatSeal(t.Context(), nativeDir, ownerID, 1, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	reopened.InstallFloatSeal(rebuilt, 0)
	recovered, err := OpenUploadedBlocks(t.Context(), root, reopened, false)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered.Published(testTenant, id) {
		t.Fatal("restart lost a committed upload")
	}
	check(reopened, 2, 3)
	checkProbe(reopened)
}

func TestUploadedBlockRejectsCorruptChunk(t *testing.T) {
	root := t.TempDir()
	src := writeSourceBlock(t, blockBounds{100, 200}, []testSeries{
		{labels: []prom.Label{{Name: "__name__", Value: "uploaded"}}, times: [][]int64{{110, 125}}},
	}, nil)
	name := filepath.Join(src, "chunks", "000001")
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x80
	if err := os.WriteFile(name, data, 0600); err != nil {
		t.Fatal(err)
	}
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	sink, err := OpenUploadedBlocks(t.Context(), root, reader, false)
	if err != nil {
		t.Fatal(err)
	}
	id := filepath.Base(src)
	if err := sink.Publish(t.Context(), testTenant, src); err == nil || sink.Published(testTenant, id) {
		t.Fatalf("corrupted upload was accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sink.dir, uploadTenantKey(testTenant), id)); !os.IsNotExist(err) {
		t.Fatalf("corrupted upload created a visible block: %v", err)
	}
}
