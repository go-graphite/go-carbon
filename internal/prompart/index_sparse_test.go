//go:build linux || darwin

package prompart

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
)

func TestSparseIndexSelectParity(t *testing.T) {
	root := t.TempDir()
	right := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{0, 20}, []testSeries{
		{labels: []prom.Label{{Name: "Area", Value: "a"}, {Name: prom.NameLabel, Value: "alpha"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: "Area", Value: "b"}, {Name: prom.NameLabel, Value: "delta"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: "Area", Value: "c"}, {Name: prom.NameLabel, Value: "alpha"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}}, times: [][]int64{{0, 10}, {14, 19}}},
	}, nil)
	for _, source := range []string{importFixture(t), right} {
		if _, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: source, Tenant: testTenant, Root: root, BatchSeries: 8, PartBytes: DefaultPartBytes,
			PrepareIndexImages: true, BuildSparseIndex: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	options := ReaderOptions{UseImportedIndexes: true, PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20}
	mapped := openTestReader(t, root, options)
	options.SparseIndexMinAge = time.Hour
	sparse := openTestReader(t, root, options)
	for _, block := range sparse.blocks {
		for _, part := range block.parts {
			if part.sparse == nil || part.mapped != nil || part.sparse.full != nil {
				t.Fatal("sparse open mapped an index")
			}
		}
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 19}
	equal := prom.Matcher{Name: prom.NameLabel, Type: "=", Value: "alpha"}
	for _, matchers := range [][]prom.Matcher{
		{equal},
		{equal, {Name: "optional", Type: "=", Value: ""}, {Name: "Area", Type: "!~", Value: "b"}},
		{{Name: prom.NameLabel, Type: "=", Value: "unknown_metric"}},
		{{Name: prom.NameLabel, Type: "=", Value: "beta"}},
	} {
		req.Matchers = matchers
		checkSparseParity(t, sparse, mapped, req)
	}
	for _, block := range sparse.blocks {
		if block.parts[0].sparse.full != nil {
			t.Fatal("a finite metric lookup opened the full index")
		}
	}
	req.Matchers = []prom.Matcher{equal}
	for _, limits := range []prom.QueryLimits{{MaxFetchedSeries: 1}, {MaxFetchedChunks: 1}, {MaxSamples: 1}} {
		_, want := mapped.SelectWithLimits(t.Context(), req, limits)
		_, got := sparse.SelectWithLimits(t.Context(), req, limits)
		if got == nil || want == nil || got.Error() != want.Error() {
			t.Fatalf("limits %+v: sparse %v; mapped %v", limits, got, want)
		}
	}

	req.Matchers = []prom.Matcher{{Name: prom.NameLabel, Type: "=~", Value: "alpha|gamma"}}
	checkSparseParity(t, sparse, mapped, req)
	for _, block := range sparse.blocks {
		full := block.parts[0].sparse.full
		if full == nil || full.mapped == nil {
			t.Fatal("unsupported query did not open the verified mmap fallback")
		}
	}
}

func checkSparseParity(t *testing.T, sparse, mapped *Reader, req prom.SelectRequest) {
	t.Helper()
	for _, labelsOnly := range []bool{false, true} {
		req.LabelsOnly = labelsOnly
		if got, want := selectImageResponse(t, sparse, req), selectImageResponse(t, mapped, req); !bytes.Equal(got, want) {
			t.Fatalf("response differs with matchers %v, labels-only=%t", req.Matchers, labelsOnly)
		}
	}
	for _, name := range []string{"", prom.NameLabel, "Area"} {
		req.Label = name
		want, err := mapped.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := sparse.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("label %q: sparse %v, %v; mapped %v", name, got, err, want)
		}
	}
}

func TestSparseIndexCrossesFrames(t *testing.T) {
	t.Parallel()
	series := make([]testSeries, 320)
	for i := range series {
		metric := "alpha"
		if i >= len(series)/2 {
			metric = "beta"
		}
		series[i] = testSeries{
			labels: []prom.Label{
				{Name: prom.NameLabel, Value: metric},
				{Name: "example_label", Value: fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 256))},
			},
			times: [][]int64{{0, 7}},
		}
	}
	src := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{0, 8}, series, nil)
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Tenant: testTenant, Root: t.TempDir(), BatchSeries: len(series), PartBytes: DefaultPartBytes,
		PrepareIndexImages: true, BuildSparseIndex: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	options := ReaderOptions{UseImportedIndexes: true}
	mapped := openTestReader(t, report.Inventory, options)
	options.SparseIndexMinAge = time.Hour
	sparse := openTestReader(t, report.Inventory, options)
	part := sparse.blocks[0].parts[0].sparse
	if part == nil || len(part.directory.frames) < 3 {
		t.Fatal("fixture did not open a multi-frame sparse directory")
	}
	fixture := exportS3Fixture(t, report.Inventory)
	cfg := fixture.endpoint(t, nil)
	cfg.QueryReadWorkers = 2
	remote, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	for _, metric := range []string{"alpha", "beta"} {
		req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 7,
			Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: metric}},
		}
		checkSparseParity(t, sparse, mapped, req)
		checkSparseParity(t, remote, mapped, req)
	}
	if part.full != nil || remote.blocks[0].parts[0].sparse.full != nil {
		t.Fatal("multi-frame lookup opened the full index")
	}
}

func TestSparseIndexOldPartsAndOfflinePreparation(t *testing.T) {
	root := t.TempDir()
	fixture := importFixture(t)
	options := BatchImportOptions{
		Source: fixture, Tenant: testTenant, Root: root, BatchSeries: 1, PartBytes: DefaultPartBytes, PrepareIndexImages: true,
	}
	report, err := ImportBatch(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	mappedOptions := ReaderOptions{UseImportedIndexes: true, SparseIndexMinAge: time.Hour}
	old := openTestReader(t, root, mappedOptions)
	for _, part := range old.blocks[0].parts {
		if part.sparse != nil || part.mapped == nil {
			t.Fatal("pre-sparse inventory did not use the mmap reader")
		}
	}
	if n, err := PrepareSparseIndexes(t.Context(), report.Inventory); err != nil || n != 3 {
		t.Fatalf("prepared %d parts, want 3: %v", n, err)
	}
	current := openTestReader(t, root, mappedOptions)
	first := readBatchFixture(t, report.Inventory).Parts[0]
	path := filepath.Join(report.Inventory, first.name(), sparseIndexName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	options.BuildSparseIndex = true
	resumed, err := ImportBatch(t.Context(), options)
	if err != nil || resumed.ReusedParts != 3 || resumed.ManifestSHA256 != report.ManifestSHA256 {
		t.Fatalf("resume %+v, %v; original %+v", resumed, err, report)
	}
	if next, err := os.Stat(path); err != nil || !os.SameFile(info, next) {
		t.Fatalf("resumed importer replaced prepared directory: %v", err)
	}
	for _, part := range current.blocks[0].parts {
		if part.sparse == nil || part.mapped != nil {
			t.Fatal("prepared old part did not open sparsely")
		}
	}
	mappedOptions.SparseIndexMinAge = 0
	disabled := openTestReader(t, root, mappedOptions)
	if p := disabled.blocks[0].parts[0]; p.sparse != nil || p.mapped == nil {
		t.Fatal("disabled sparse option changed the reader representation")
	}
	mappedOptions.SparseIndexMinAge = time.Duration(math.MaxInt64)
	young := openTestReader(t, root, mappedOptions)
	if p := young.blocks[0].parts[0]; p.sparse != nil || p.mapped == nil {
		t.Fatal("part younger than the minimum age used sparse reads")
	}
}

func TestSparseIndexTamper(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Tenant: testTenant, Root: t.TempDir(), BatchSeries: 8,
		PartBytes: DefaultPartBytes, PrepareIndexImages: true, BuildSparseIndex: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	part := readBatchFixture(t, report.Inventory).Parts[0]
	dir := filepath.Join(report.Inventory, part.name())
	options := ReaderOptions{UseImportedIndexes: true}
	mapped := openTestReader(t, report.Inventory, options)
	options.SparseIndexMinAge = time.Hour
	flipSealedByte(t, filepath.Join(dir, sparseIndexName))
	fallback := openTestReader(t, report.Inventory, options)
	if p := fallback.blocks[0].parts[0]; p.sparse != nil || p.mapped == nil {
		t.Fatal("changed directory with stale receipt did not fall back")
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "alpha"}},
	}
	checkSparseParity(t, fallback, mapped, req)
	if n, err := PrepareSparseIndexes(t.Context(), report.Inventory); err != nil || n != 1 {
		t.Fatalf("reprepared %d parts, want 1: %v", n, err)
	}
	sparse := openTestReader(t, report.Inventory, options)
	if sparse.blocks[0].parts[0].sparse == nil {
		t.Fatal("replacement sparse directory did not open")
	}
	// The initial boundary reads do not populate the query frame cache.
	flipSealedByte(t, filepath.Join(dir, indexName))
	if rows, err := sparse.Select(t.Context(), req); !errors.Is(err, errSparseIndex) || rows != nil {
		t.Fatalf("changed canonical frame returned %v, %v", rows, err)
	}
}

func TestSparseIndexDirectoryBounds(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Tenant: testTenant, Root: t.TempDir(), BatchSeries: 8,
		PartBytes: DefaultPartBytes, BuildSparseIndex: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	entry := readBatchFixture(t, report.Inventory).Parts[0]
	digest, err := entry.digest()
	if err != nil {
		t.Fatal(err)
	}
	options := ReaderOptions{SparseIndexMinAge: time.Hour}
	part := openTestReader(t, report.Inventory, options).blocks[0].parts[0]
	if part.sparse == nil {
		t.Fatal("fixture did not use sparse index")
	}
	original := mustRead(t, filepath.Join(report.Inventory, entry.name(), sparseIndexName))
	const header = len(sparseIndexMagic) + len(digest)
	directory := &sparseDirectoryReader{Reader: bytes.NewReader(original[header:])}
	rawSize := directory.u()
	frameAt := len(original) - directory.Len()
	lastAt := frameAt + int((rawSize-1)/dataBlockSize+1)*sparseFrameBytes
	directory.Reset(original[lastAt:])
	_ = directory.u() // Last raw index offset.
	_ = directory.u() // Last raw data offset.
	countAt := len(original) - directory.Len()
	_ = directory.u()
	firstAt := len(original) - directory.Len()

	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"wrong descriptor", func(b []byte) []byte { b[len(sparseIndexMagic)] ^= 1; return b }},
		{"excess raw range", func(b []byte) []byte { return binary.AppendUvarint(b[:header], math.MaxUint64) }},
		{"empty compressed frame", func(b []byte) []byte { clear(b[frameAt : frameAt+4]); return b }},
		{"last row past end", func(b []byte) []byte { return binary.AppendUvarint(b[:lastAt], rawSize) }},
		{"excess spans", func(b []byte) []byte { return binary.AppendUvarint(b[:countAt], math.MaxUint64) }},
		{"invalid first row offset", func(b []byte) []byte { b[firstAt] = 0; return b }},
		{"truncated span", func(b []byte) []byte { return b[:len(b)-1] }},
		{"trailing data", func(b []byte) []byte { return append(b, 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := readSparseDirectory(tc.edit(bytes.Clone(original)), digest, part.desc); !errors.Is(err, errSparseIndex) {
				t.Fatalf("invalid directory accepted: %v", err)
			}
		})
	}
}
