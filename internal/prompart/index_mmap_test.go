//go:build linux || darwin

package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
)

func expandTestImageTuples(t *testing.T, raw []byte) ([]byte, int) {
	t.Helper()
	digest := v2part.Digest(raw[len(indexCompactImageMagic) : indexImageHeader-sha256.Size])
	sections, err := parseIndexSections(raw, digest)
	if err != nil {
		t.Fatal(err)
	}
	wider := slices.Clone(raw[:indexImageHeader+imageDirectorySize])
	imageOrder.PutUint64(wider[indexImageHeader+imageTupleIDs*8:], uint64(len(sections[imageTupleIDs])/3)*4)
	for i, section := range sections[:imagePairNames] {
		switch i {
		case imageTupleIDs:
			for len(section) > 0 {
				id := uint32(section[0]) | uint32(section[1])<<8 | uint32(section[2])<<16
				wider = imageOrder.AppendUint32(wider, id)
				section = section[3:]
			}
		case imageTupleEnds:
			for len(section) > 0 {
				wider = imageOrder.AppendUint32(wider, imageOrder.Uint32(section)/3*4)
				section = section[4:]
			}
		default:
			wider = append(wider, section...)
		}
	}
	end := len(wider)
	endOfPairs := len(raw) - len(sections[imagePairValueOrder])
	tail := endOfPairs - imagePairDirectorySize
	for _, section := range sections[imagePairNames:imagePairValueOrder] {
		tail -= len(section)
	}
	return append(wider, raw[tail:endOfPairs]...), end
}

func TestMappedIndexSelectParity(t *testing.T) {
	root, compactRoot := t.TempDir(), t.TempDir()
	left := importFixture(t)
	right := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{0, 20}, []testSeries{
		{labels: []prom.Label{{Name: "Area", Value: "a"}, {Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: "east"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: "Area", Value: "b"}, {Name: prom.NameLabel, Value: "delta"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: "Area", Value: "c"}, {Name: prom.NameLabel, Value: "alpha"}, {Name: "group", Value: "x"}, {Name: "optional", Value: "west"}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: "Area", Value: "d"}, {Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: ""}}, times: [][]int64{{0, 19}}},
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}}, times: [][]int64{{0, 10}, {14, 19}}},
	}, nil)
	for _, src := range []string{left, right} {
		options := BatchImportOptions{
			Source: src, Root: root, Tenant: testTenant, BatchSeries: 8, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataLegacy,
		}
		if _, err := ImportBatch(t.Context(), options); err != nil {
			t.Fatal(err)
		}
		options.Root, options.SourceDataFormat = compactRoot, SourceDataCompact
		options.PrepareIndexImages, options.BuildSparseIndex = true, true
		if _, err := ImportBatch(t.Context(), options); err != nil {
			t.Fatal(err)
		}
	}
	images := t.TempDir()
	before := sealedObjectHashes(t, root)
	prepareTestImages(t, root, images, 2)
	firstImages := sealedObjectHashes(t, images)
	prepareTestImages(t, root, images, 2)
	if !reflect.DeepEqual(firstImages, sealedObjectHashes(t, images)) {
		t.Fatal("repeated preparation changed image bytes")
	}
	legacyImages := t.TempDir()
	hashImages := t.TempDir()
	files, err := filepath.Glob(filepath.Join(images, "*.mmap"))
	if err != nil {
		t.Fatal(err)
	}
	withPairs := 0
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !compactIndexImage(string(raw[:len(indexImageMagic)])) {
			t.Fatal("small dictionary used full-width IDs")
		}
		// S4 appends its value order to the unmodified S3 payload.
		digest := v2part.Digest(raw[len(indexImageMagic) : indexImageHeader-sha256.Size])
		sections, err := parseIndexSections(raw, digest)
		if err != nil {
			t.Fatal(err)
		}
		hashOnly := slices.Clone(raw[:len(raw)-len(sections[imagePairValueOrder])])
		copy(hashOnly, indexCompactImageMagic)
		if err := os.WriteFile(filepath.Join(hashImages, filepath.Base(path)), rehashTestImage(hashOnly), 0400); err != nil {
			t.Fatal(err)
		}
		// Recreate a pre-compact image for the compatibility check below.
		// Leave one legacy image with pair postings and omit them in the other.
		var end int
		raw, end = expandTestImageTuples(t, raw)
		if end+imagePairDirectorySize < len(raw) {
			withPairs++
			copy(raw, indexPairImageMagic)
		} else {
			raw = raw[:end]
			copy(raw, indexImageMagic)
		}
		raw = rehashTestImage(raw)
		if err := os.WriteFile(filepath.Join(legacyImages, filepath.Base(path)), raw, 0400); err != nil {
			t.Fatal(err)
		}
	}
	if withPairs != 1 {
		t.Fatalf("wrote %d pair images, want one", withPairs)
	}
	options := ReaderOptions{PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20}
	decoded := openTestReader(t, root, options)
	options.MmapIndexDir = images
	options.LabelResidentBytes = 8 << 20
	mapped := openTestReader(t, root, options)
	uncached := openTestReader(t, root, ReaderOptions{MmapIndexDir: images})
	legacy := openTestReader(t, root, ReaderOptions{MmapIndexDir: legacyImages, LabelResidentBytes: options.LabelResidentBytes})
	hashOnly := openTestReader(t, root, ReaderOptions{MmapIndexDir: hashImages, LabelResidentBytes: options.LabelResidentBytes})
	compactOptions := ReaderOptions{UseImportedIndexes: true, PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20}
	compact := openTestReader(t, compactRoot, compactOptions)
	compactOptions.SparseIndexMinAge = time.Hour
	sparse := openTestReader(t, compactRoot, compactOptions)
	for _, reader := range []*Reader{mapped, uncached, legacy, hashOnly, compact} {
		for _, block := range reader.blocks {
			for _, part := range block.parts {
				if part.mapped == nil || part.runs != nil || part.keys != nil {
					t.Fatal("eligible part did not use only the mapped representation")
				}
			}
		}
	}

	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []prom.Matcher
	}{
		{name: "overlap and special float bits", start: -10, end: 19},
		{name: "source-ordered metric postings", start: -10, end: 19, matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "alpha"}}},
		{name: "metric and missing label", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Type: "=~", Value: "alpha|gamma"}, {Name: "optional", Type: "=", Value: ""},
		}},
		{name: "label changes position between rows", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Type: "=", Value: "alpha"}, {Name: "optional", Type: "=~", Value: "east|west"},
		}},
		{name: "pair equality and finite set intersect", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: "Area", Type: "=~", Value: "a|c"}, {Name: "optional", Type: "=", Value: "west"},
			{Name: "group", Type: "!=", Value: "y"},
		}},
		{name: "pair intersection is empty", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: "Area", Type: "=", Value: "a"}, {Name: "optional", Type: "=", Value: "west"},
		}},
		{name: "absent label equality is empty", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: "absent", Type: "=", Value: "east"},
		}},
		{name: "empty alternative includes absent and explicit empty", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: "optional", Type: "=~", Value: "east|"},
		}},
		{name: "general regexp checks candidate rows", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: "Area", Type: "=~", Value: "a|b|c"}, {Name: "optional", Type: "=~", Value: ".+st"},
		}},
		{name: "negative matcher includes absent and empty labels", start: -10, end: 19, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Type: "=", Value: "alpha"}, {Name: "optional", Type: "!=", Value: "east"},
		}},
		{name: "inclusive chunk edge", start: 14, end: 14},
		{name: "between chunks", start: 11, end: 13},
		{name: "fully deleted chunk", start: 1, end: 2, matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "beta"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := prom.SelectRequest{Tenant: testTenant, Start: tc.start, End: tc.end, Matchers: tc.matchers}
			for _, labelsOnly := range []bool{false, true} {
				req.LabelsOnly = labelsOnly
				want := selectImageResponse(t, decoded, req)
				for _, reader := range []*Reader{legacy, hashOnly, mapped, uncached, compact, sparse} {
					// Hit the mapped labels after each image's first two visits.
					for range 3 {
						if got := selectImageResponse(t, reader, req); !bytes.Equal(got, want) {
							t.Fatalf("labels-only=%t: mapped and decoded response bytes differ", labelsOnly)
						}
					}
				}
			}
			for _, label := range []string{"", "optional", prom.NameLabel} {
				req.Label = label
				want, err := decoded.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
				if err != nil {
					t.Fatal(err)
				}
				got, err := mapped.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
				if err != nil || !slices.Equal(want, got) {
					t.Fatalf("mapped discovery %v, %v; decoded %v", got, err, want)
				}
			}
		})
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 19}
	limits := []prom.QueryLimits{{MaxFetchedSeries: 1}, {MaxFetchedChunks: 1}, {MaxSamples: 1}}
	for _, limit := range limits {
		_, want := decoded.SelectWithLimits(t.Context(), req, limit)
		for _, reader := range []*Reader{mapped, compact, sparse} {
			_, got := reader.SelectWithLimits(t.Context(), req, limit)
			if got == nil || want == nil || got.Error() != want.Error() {
				t.Fatalf("limits %+v: got %v; decoded %v", limit, got, want)
			}
		}
	}
	narrow := req
	narrow.Matchers = []prom.Matcher{{Name: "optional", Type: "=~", Value: "east|west"}}
	for _, limit := range limits {
		_, want := legacy.SelectWithLimits(t.Context(), narrow, limit)
		_, got := mapped.SelectWithLimits(t.Context(), narrow, limit)
		if got == nil || want == nil || got.Error() != want.Error() {
			t.Fatalf("pair postings limits %+v: mapped %v; legacy %v", limit, got, want)
		}
	}
	rows, err := mapped.Select(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Label = prom.NameLabel
	names, err := mapped.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := mapped.Close(); err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 || rows[0].Labels.Get("Area") != "a" || !slices.Equal(names, []string{"alpha", "beta", "delta", "gamma"}) {
		t.Fatalf("escaped labels did not survive unmapping: %v, %v", rows, names)
	}
	if after := sealedObjectHashes(t, root); !reflect.DeepEqual(after, before) {
		t.Fatal("image preparation or serving changed emitted part or inventory bytes")
	}
}

func TestMappedIndexRejectsInvalidImages(t *testing.T) {
	source := writeSourceBlock(t, blockBounds{0, 20}, []testSeries{
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "alpha"}, {Name: "optional", Value: "east"}}, times: [][]int64{{0, 19}}},
	}, nil)
	inventory := runBatchFixture(t, source, 8, DefaultPartBytes).Inventory
	images := t.TempDir()
	prepareTestImages(t, inventory, images, 1)
	entry := readBatchFixture(t, inventory).Parts[0]
	digest, err := entry.digest()
	if err != nil {
		t.Fatal(err)
	}
	name := indexImageName(digest)
	path := filepath.Join(images, name)
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoded := openTestReader(t, inventory, ReaderOptions{})
	partRoot, err := os.OpenRoot(filepath.Join(inventory, entry.name()))
	if err != nil {
		t.Fatal(err)
	}
	defer partRoot.Close()
	canonicalPart, err := openPart(partRoot, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer canonicalPart.close()
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
	want := selectImageResponse(t, decoded, req)
	imageRoot, err := os.OpenRoot(images)
	if err != nil {
		t.Fatal(err)
	}
	defer imageRoot.Close()
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"wrong source digest", func(b []byte) []byte { b[len(indexImageMagic)] ^= 1; return b }},
		{"wrong payload digest", func(b []byte) []byte { b[len(b)-1] ^= 1; return b }},
		{"truncated header", func(b []byte) []byte { return b[:indexImageHeader-1] }},
		{"truncated payload", func(b []byte) []byte { return b[:len(b)-1] }},
		{"misaligned section size", func(b []byte) []byte {
			b[indexImageHeader+imageTupleIDs*8] |= 1
			return rehashTestImage(b)
		}},
		{"misaligned tuple offset", func(b []byte) []byte {
			sections, err := parseIndexSections(b, digest)
			if err != nil {
				t.Fatal(err)
			}
			sections[imageTupleEnds][0] |= 1
			return rehashTestImage(b)
		}},
		{"out of bounds tuple ID", func(b []byte) []byte {
			sections, err := parseIndexSections(b, digest)
			if err != nil {
				t.Fatal(err)
			}
			copy(sections[imageTupleIDs], []byte{0xff, 0xff, 0xff})
			return rehashTestImage(b)
		}},
		{"out of bounds pair posting offset", func(b []byte) []byte {
			sections, err := parseIndexSections(b, digest)
			if err != nil {
				t.Fatal(err)
			}
			imageOrder.PutUint32(sections[imagePairs][8:], ^uint32(0))
			return rehashTestImage(b)
		}},
		{"out of bounds pair row", func(b []byte) []byte {
			sections, err := parseIndexSections(b, digest)
			if err != nil {
				t.Fatal(err)
			}
			imageOrder.PutUint32(sections[imagePairPostings], 1)
			return rehashTestImage(b)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replaceTestImage(t, path, tc.mutate(bytes.Clone(original)))
			m, _, _, err := verifyMappedIndex(t.Context(), imageRoot, digest, canonicalPart)
			if m != nil || !errors.Is(err, errIndexImage) {
				t.Fatalf("invalid image mapped or returned wrong error: %v", err)
			}
			r := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: images})
			if r.blocks[0].parts[0].mapped != nil || !bytes.Equal(selectImageResponse(t, r, req), want) {
				t.Fatal("invalid image did not fall back to the decoded answer")
			}
		})
	}

	replaceTestImage(t, path, original)
	canonical := filepath.Join(inventory, entry.name(), indexName)
	badIndex, err := os.ReadFile(canonical)
	if err != nil {
		t.Fatal(err)
	}
	badIndex[len(badIndex)-1] ^= 1
	replaceTestImage(t, canonical, badIndex)
	if r, err := OpenReaderWithOptions(t.Context(), inventory, ReaderOptions{MmapIndexDir: images}); err == nil {
		r.Close()
		t.Fatal("valid image hid canonical index damage")
	}
}

func TestMappedIndexCancellationReleasesMaps(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 8, DefaultPartBytes).Inventory
	images := t.TempDir()
	prepareTestImages(t, inventory, images, 1)
	reader := openTestReader(t, inventory, ReaderOptions{MmapIndexDir: images, PostingsCacheBytes: 8 << 10})
	m := reader.blocks[0].parts[0].mapped
	if m == nil {
		t.Fatal("no mapping to release")
	}
	release := m.release
	closed := 0
	m.release = func() error {
		closed++
		return release()
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10}
	testSelectCancellationAndClose(t, reader, req)
	if closed != 1 || m.runs != nil {
		t.Fatalf("Close did not release and clear the mapping: releases=%d", closed)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if r, err := OpenReaderWithOptions(ctx, inventory, ReaderOptions{MmapIndexDir: images}); r != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled open = %v, %v", r, err)
	}
}

func prepareTestImages(t *testing.T, inventory, images string, want int) {
	t.Helper()
	if n, err := PrepareIndexImages(t.Context(), inventory, images); err != nil || n != want {
		t.Fatalf("prepared %d images, %v; want %d", n, err, want)
	}
}

func selectImageResponse(t *testing.T, r *Reader, req prom.SelectRequest) []byte {
	t.Helper()
	rows, err := r.Select(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	var response bytes.Buffer
	if err := prom.WriteSelectResponse(t.Context(), &response, rows); err != nil {
		t.Fatal(err)
	}
	return response.Bytes()
}

func sealedObjectHashes(t *testing.T, root string) map[string][sha256.Size]byte {
	t.Helper()
	out := make(map[string][sha256.Size]byte)
	if err := fs.WalkDir(os.DirFS(root), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			return err
		}
		out[path] = sha256.Sum256(data)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func rehashTestImage(b []byte) []byte {
	sum := sha256.Sum256(b[indexImageHeader:])
	copy(b[indexImageHeader-sha256.Size:indexImageHeader], sum[:])
	return b
}

func replaceTestImage(t *testing.T, dest string, data []byte) {
	t.Helper()
	staged := dest + ".test-replace"
	if err := os.WriteFile(staged, data, 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(staged, dest); err != nil {
		t.Fatal(err)
	}
}

func TestMappedRegexValuePostings(t *testing.T) {
	series := make([]testSeries, 0, 2048)
	for i := 0; i < cap(series); i++ {
		key := []prom.Label{{Name: prom.NameLabel, Value: "sample"}, {Name: "id", Value: strconv.Itoa(i + 10000)}}
		switch i % 8 {
		case 0:
		case 1:
			key = append(key, prom.Label{Name: "pod", Value: ""})
		default:
			values := []string{"api-01", "api-02", "API-03", "api-", "nginx", "with\nnewline"}
			key = append(key, prom.Label{Name: "pod", Value: values[i%8-2]})
		}
		series = append(series, testSeries{labels: key, times: [][]int64{{0, 19}}})
	}
	source := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{0, 20}, series, nil)
	root, images := t.TempDir(), t.TempDir()
	if _, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: source, Root: root, Tenant: testTenant, BatchSeries: 4096, PartBytes: DefaultPartBytes,
	}); err != nil {
		t.Fatal(err)
	}
	prepareTestImages(t, root, images, 1)
	reader := openTestReader(t, root, ReaderOptions{MmapIndexDir: images})
	m := reader.blocks[0].parts[0].mapped
	if m == nil || len(m.pairValueOrder) == 0 {
		t.Fatal("reader did not map the value-ordered image")
	}
	for _, tc := range []struct {
		name     string
		kind     labels.MatchType
		pattern  string
		narrow   bool
		fallback bool
	}{
		{name: "prefix", kind: labels.MatchRegexp, pattern: "api-.+"},
		{name: "absent prefix", kind: labels.MatchRegexp, pattern: "missing-.+"},
		{name: "anchors", kind: labels.MatchRegexp, pattern: "^api-[0-9]+$"},
		{name: "alternation", kind: labels.MatchRegexp, pattern: "api-[0-9]+|ngin."},
		{name: "case insensitive", kind: labels.MatchRegexp, pattern: "(?i)api-.+"},
		{name: "missing and empty", kind: labels.MatchRegexp, pattern: "api-.+|^$"},
		{name: "finite with empty", kind: labels.MatchRegexp, pattern: "api-01|"},
		{name: "negative prefix keeps missing", kind: labels.MatchNotRegexp, pattern: "api-.+"},
		{name: "negative without missing", kind: labels.MatchNotRegexp, pattern: "api-.+|^$"},
		{name: "finite exclusion", kind: labels.MatchNotRegexp, pattern: "api-01|nginx"},
		{name: "newline", kind: labels.MatchRegexp, pattern: "(?s)with.+"},
		{name: "finite fast path", kind: labels.MatchRegexp, pattern: "api-01|nginx", fallback: true},
		{name: "small shortlist", kind: labels.MatchRegexp, pattern: ".+", narrow: true, fallback: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matchers := []*labels.Matcher{labels.MustNewMatcher(tc.kind, "pod", tc.pattern)}
			if tc.narrow {
				matchers = append(matchers, labels.MustNewMatcher(labels.MatchEqual, "id", "10005"))
			}
			base, err := m.candidates(t.Context(), matchers)
			if err != nil {
				t.Fatal(err)
			}
			got, residual, err := m.refinePairMatchers(t.Context(), base, matchers)
			if err != nil {
				t.Fatal(err)
			}
			if tc.fallback != slices.Contains(residual, matchers[0]) {
				t.Fatalf("fallback=%t, residual=%v", tc.fallback, residual)
			}
			var actual, want []int
			for _, span := range got {
				for row := span.start; row < span.end; row++ {
					if m.matches(int(row), residual) {
						actual = append(actual, int(row))
					}
				}
			}
			for row := range m.rowCount() {
				if m.matches(row, matchers) {
					want = append(want, row)
				}
			}
			if !slices.Equal(actual, want) {
				t.Fatalf("value postings returned %v, row matcher returned %v", actual, want)
			}
		})
	}
}
