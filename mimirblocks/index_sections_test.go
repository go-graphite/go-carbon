package mimirblocks

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// spec: Mimir history covers a 270 MiB index section in at most 3 contiguous range GETs of at most 128 MiB each.
func TestPerfIndexSectionRuns(t *testing.T) {
	const mib = 1 << 20
	for _, size := range []int64{0, 12, 128 * mib, 270 * mib} {
		const start = 101
		next, end := int64(start), start+size
		calls := 0
		for offset, length := range sectionRuns(start, end, sectionRunBytes) {
			if offset != next || length <= 0 || length > 128*mib || offset+length > end {
				t.Fatalf("section of %d bytes: invalid range at %d with length %d, next offset %d", size, offset, length, next)
			}
			next += length
			calls++
		}
		if next != end || calls > 3 {
			t.Errorf("section of %d bytes: %d ranges cover %d bytes (want full coverage in at most 3)", size, calls, next-start)
		}
	}
}

func TestIndexSectionStreamMatches16MiBRuns(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	path := s3TestBlock(t, filepath.Join(root, "examples", "archive"), "sample")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	w, err := index.NewWriter(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	for _, symbol := range []string{"__name__", "sample"} {
		if err := w.AddSymbol(symbol); err != nil {
			t.Fatal(err)
		}
	}
	// Cross the old request boundary with a short tail. Unused symbols keep
	// the postings table small and make the sections deliberately asymmetric.
	padding := strings.Repeat("x", maxIndexString-3)
	for i := range 17 {
		if err := w.AddSymbol(fmt.Sprintf("z%02d%s", i, padding)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.AddSeries(0, labels.FromStrings("__name__", "sample")), w.Close()); err != nil {
		t.Fatal(err)
	}
	idx, cfg := openSectionTestIndex(t, root)
	dir := t.TempDir()
	reference := filepath.Join(dir, "reference")
	if err := buildIndexSections(ctx, reference, idx.object, idx.mappedHeader, 16<<20); err != nil {
		t.Fatal(err)
	}

	start := idx.symbolOffset(0)
	length := idx.SymbolEnd - start
	if length <= 16<<20 || length >= sectionRunBytes {
		t.Fatalf("fixture symbol section is %d bytes", length)
	}
	var attempts atomic.Int32
	obj := sectionTestObject(t, idx.object, cfg, start, length, func(resp *http.Response) {
		if attempts.Add(1) != 1 {
			return
		}
		// Commit one incorrect chunk to the temp file, then fail mid-run.
		// The successful retry must request and overwrite the entire run.
		var first [1]byte
		if _, err := io.ReadFull(resp.Body, first[:]); err != nil {
			t.Error(err)
			return
		}
		first[0] ^= 0xff
		resp.Body = sectionTestBody{
			Reader: io.MultiReader(bytes.NewReader(first[:]), io.LimitReader(resp.Body, sectionCopyBuffer)),
			Closer: resp.Body,
		}
	})
	candidate := filepath.Join(dir, "candidate")
	if err := buildIndexSections(ctx, candidate, obj, idx.mappedHeader, sectionRunBytes); err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("full symbol-range attempts = %d, want 2", got)
	}
	want, err := os.ReadFile(reference)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(candidate)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("streamed and 16 MiB sidecars differ (%d and %d bytes)", len(got), len(want))
	}
}

func TestIndexSectionStreamRejectsInvalidResponses(t *testing.T) {
	root := t.TempDir()
	s3TestBlock(t, filepath.Join(root, "examples", "archive"), "sample")
	idx, cfg := openSectionTestIndex(t, root)
	start := idx.symbolOffset(0)
	for _, tt := range []struct {
		name, message string
		attempts      int32
		change        func(*http.Response)
	}{
		{"short", "unexpected EOF", 2, func(r *http.Response) {
			r.Body = sectionTestBody{Reader: io.LimitReader(r.Body, 1), Closer: r.Body}
		}},
		{"range", "invalid S3 content range", 1, func(r *http.Response) {
			r.Header.Set("Content-Range", "bytes 0-1/2")
		}},
		{"length", "invalid S3 content length", 1, func(r *http.Response) {
			r.Header.Set("Content-Length", "1")
			r.ContentLength = 1
		}},
		{"etag", "S3 object ETag changed", 1, func(r *http.Response) {
			r.Header.Set("ETag", `"changed"`)
		}},
		{"excess", "S3 body exceeds content length", 1, func(r *http.Response) {
			r.Body = sectionTestBody{Reader: io.MultiReader(r.Body, strings.NewReader("x")), Closer: r.Body}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var attempts atomic.Int32
			obj := sectionTestObject(t, idx.object, cfg, start, idx.SymbolEnd-start, func(resp *http.Response) {
				attempts.Add(1)
				tt.change(resp)
			})
			dir := t.TempDir()
			name := filepath.Join(dir, "index"+sectionsExt)
			if err := buildIndexSections(t.Context(), name, obj, idx.mappedHeader, sectionRunBytes); err == nil ||
				!strings.Contains(err.Error(), tt.message) {
				t.Fatalf("build error = %v, want %q", err, tt.message)
			}
			if got := attempts.Load(); got != tt.attempts {
				t.Fatalf("range attempts = %d, want %d", got, tt.attempts)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("failed build left entries %v, error %v", entries, err)
			}
		})
	}
}

type sectionTestBody struct {
	io.Reader
	io.Closer
}

func openSectionTestIndex(t *testing.T, root string) (*sparseIndex, S3Config) {
	t.Helper()
	cfg := S3Config{
		Client: s3fixture.Open(t, root).Client, Bucket: "examples", Prefix: "archive", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, PageCacheBytes: pageBytes,
	}
	blocks, err := OpenS3Blocks(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closeBlocks(blocks) })
	return blocks[0].index.(*sparseIndex), cfg
}

func sectionTestObject(t *testing.T, original *remoteObject, cfg S3Config, start, length int64, change func(*http.Response)) *remoteObject {
	t.Helper()
	span := boundedObjectRange(start, length)
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = pageHTTPClient(func(r *http.Request) (*http.Response, error) {
		resp, err := client.Do(r)
		if err == nil && r.Method == http.MethodGet && r.Header.Get("Range") == span {
			if r.Header.Get("If-Match") != original.etag {
				t.Errorf("If-Match = %q, want %q", r.Header.Get("If-Match"), original.etag)
			}
			change(resp)
		}
		return resp, err
	})
	bucket, err := NewS3Bucket(t.Context(), cfg.Client, cfg.Bucket, cfg.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	obj := *original
	obj.bucket = bucket
	return &obj
}

// spec: Reopening Mimir history with 1 verified index-section sidecar makes 0 additional index GETs to look up the metric name.
func TestPerfIndexSectionsCache(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	blockRoot := filepath.Join(root, "examples", "archive")
	donor := s3TestBlock(t, blockRoot, "sample")
	// Enough symbols and values to cross the page-path restart strides.
	if err := os.Remove(donor); err != nil {
		t.Fatal(err)
	}
	writeIndex := func(metric string) {
		t.Helper()
		w, err := index.NewWriter(ctx, donor)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		values := make([]string, postingStride+5)
		for i := range values {
			values[i] = fmt.Sprintf("v%04d", i)
		}
		symbols := append([]string{"__name__", "instance", metric}, values...)
		slices.Sort(symbols)
		for _, symbol := range symbols {
			if err := w.AddSymbol(symbol); err != nil {
				t.Fatal(err)
			}
		}
		for i, value := range values {
			if err := w.AddSeries(storage.SeriesRef(i), labels.FromStrings("__name__", metric, "instance", value)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	writeIndex("sample")
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{
		Client: endpoint.Client, Bucket: "examples", Prefix: "archive", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, PageCacheBytes: pageBytes, DiskPageCacheBytes: 16 * pageBytes,
		IndexSectionsCacheBytes: 1 << 20,
	}
	open := func(c S3Config, sidecar bool) *Block {
		t.Helper()
		blocks, err := OpenS3Blocks(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		b := blocks[0]
		t.Cleanup(func() { _ = b.Close() })
		idx := b.index.(*sparseIndex)
		waitSections(t, idx)
		if present := idx.sections.Load() != nil; present != sidecar {
			t.Fatalf("index sections present = %t, want %t", present, sidecar)
		}
		return b
	}
	cached := open(cfg, true)
	pageCfg := cfg
	pageCfg.CacheDir = t.TempDir()
	pageCfg.IndexSectionsCacheBytes = 0
	pagePath := open(pageCfg, false)
	got, want := cached.index.(*sparseIndex), pagePath.index.(*sparseIndex)
	for ref := uint32(0); ref < want.SymbolCount; ref++ {
		a, aErr := got.symbol(ctx, ref)
		b, bErr := want.symbol(ctx, ref)
		if err := errors.Join(aErr, bErr); err != nil || a != b {
			t.Fatalf("symbol %d: sidecar %q, page %q, err %v", ref, a, b, err)
		}
	}
	for _, name := range []string{"", "__name__", "instance", "absent"} {
		a, aErr := cached.Labels(ctx, name)
		b, bErr := pagePath.Labels(ctx, name)
		if err := errors.Join(aErr, bErr); err != nil || !slices.Equal(a, b) {
			t.Fatalf("labels %q: sidecar %q, page %q, err %v", name, a, b, err)
		}
	}
	for _, pattern := range []string{"v0000", "v0256", "v0260|v0002", "v02.*", "absent"} {
		wantPostings, err := want.Postings(ctx, "instance", strings.Split(pattern, "|")...)
		if err != nil {
			t.Fatal(err)
		}
		gotPostings, err := got.Postings(ctx, "instance", strings.Split(pattern, "|")...)
		if err != nil {
			t.Fatal(err)
		}
		a, aErr := index.ExpandPostings(gotPostings)
		b, bErr := index.ExpandPostings(wantPostings)
		if err := errors.Join(aErr, bErr); err != nil || !slices.Equal(a, b) {
			t.Fatalf("postings %q: sidecar %v, page %v, err %v", pattern, a, b, err)
		}
		visit := func(block *Block) []labels.Labels {
			t.Helper()
			var rows []labels.Labels
			if err := block.Visit(ctx, []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "instance", pattern)},
				false, func(ls labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
					rows = append(rows, ls)
					return nil
				}); err != nil {
				t.Fatal(err)
			}
			return rows
		}
		if a, b := visit(cached), visit(pagePath); !reflect.DeepEqual(a, b) {
			t.Fatalf("select %q: sidecar %v, page %v", pattern, a, b)
		}
	}
	sidecars, err := filepath.Glob(filepath.Join(cfg.CacheDir, "mimirblocks-v1", "*"+sectionsExt))
	if err != nil || len(sidecars) != 1 {
		t.Fatalf("sidecars %v, %v", sidecars, err)
	}
	if err := cached.Close(); err != nil {
		t.Fatal(err)
	}
	cold := endpoint.IndexGets.Load()
	checkName := func(b *Block, metric string) {
		t.Helper()
		got, err := b.Labels(ctx, "__name__")
		if err != nil || !slices.Equal(got, []string{metric}) {
			t.Fatalf("metric values = %v, %v", got, err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
	}
	checkName(open(cfg, true), "sample")
	if count := endpoint.IndexGets.Load(); count != cold {
		t.Fatalf("restart re-fetched the index: %d → %d", cold, count)
	}
	contents, err := os.ReadFile(sidecars[0])
	if err != nil {
		t.Fatal(err)
	}
	corrupt := func() {
		t.Helper()
		contents[len(contents)-1] ^= 1
		if err := os.WriteFile(sidecars[0], contents, 0600); err != nil {
			t.Fatal(err)
		}
	}
	corrupt()
	checkName(open(cfg, true), "sample")
	if count := endpoint.IndexGets.Load(); count <= cold {
		t.Fatal("damaged sidecar was reused")
	}

	// Simulate failure fetching the index magic during the optional rebuild.
	// An existing sparse header for the same ETag can still use page ranges.
	contents[len(contents)-1] ^= 1
	corrupt()
	fallback := cfg
	rebuildAttempted := false
	fallback.Client.HTTPClient = pageHTTPClient(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/index") &&
			r.Header.Get("Range") == "bytes=0-4" {
			rebuildAttempted = true
			return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header),
				Body: http.NoBody, Request: r}, nil
		}
		return cfg.Client.HTTPClient.Do(r)
	})
	checkName(open(fallback, false), "sample")
	if !rebuildAttempted {
		t.Fatal("expected the damaged sidecar to trigger a rebuild attempt")
	}
	// A local budget too small for the block must preserve the page path.
	tooSmall := cfg
	tooSmall.IndexSectionsCacheBytes = sectionsFixed
	checkName(open(tooSmall, false), "sample")
	checkName(open(cfg, true), "sample")
	before, err := os.Stat(donor)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(donor); err != nil {
		t.Fatal(err)
	}
	writeIndex("second") // Same key and length, new ETag.
	after, err := os.Stat(donor)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatal("the test must change only the object generation, not its size")
	}
	next := before.ModTime().Add(time.Second)
	if err := os.Chtimes(donor, next, next); err != nil {
		t.Fatal(err)
	}
	checkName(open(cfg, true), "second")
	if _, err := os.Stat(sidecars[0]); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale sidecar still present: %v", err)
	}
}

func waitSections(t *testing.T, idx *sparseIndex) {
	t.Helper()
	if idx.sectionsDone == nil {
		return
	}
	select {
	case <-idx.sectionsDone:
	case <-time.After(time.Second):
		t.Fatal("index sections did not finish")
	}
}

func TestIndexSectionsCancelAndPartialFetch(t *testing.T) {
	root := t.TempDir()
	s3TestBlock(t, filepath.Join(root, "examples", "archive"), "sample")
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{
		Client: endpoint.Client, Bucket: "examples", Prefix: "archive", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, PageCacheBytes: pageBytes,
	}
	ctx := t.Context()
	// Seed the sparse header so only optional work needs the index magic.
	blocks, err := OpenS3Blocks(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := closeBlocks(blocks); err != nil {
		t.Fatal(err)
	}

	cfg.IndexSectionsCacheBytes = 1 << 20
	client := cfg.Client.HTTPClient
	for _, partial := range []bool{false, true} {
		name := "cancel"
		if partial {
			name = "partial"
		}
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			stopped := make(chan struct{})
			cfg.Client.HTTPClient = pageHTTPClient(func(r *http.Request) (*http.Response, error) {
				// Intercept the optional fetch of the section CRC so a partial
				// file exists and the sparse fallback can still serve queries.
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/index") &&
					isSectionChecksum(r.Header.Get("Range")) {
					select {
					case <-started:
						return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
					default:
						close(started)
					}
					defer close(stopped)
					if partial {
						resp, err := client.Do(r)
						if err != nil {
							return nil, err
						}
						resp.Body.Close()
						resp.Body = io.NopCloser(strings.NewReader(""))
						return resp, nil
					}
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				return client.Do(r)
			})
			blocks, err := OpenS3Blocks(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = closeBlocks(blocks) })
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("optional fetch never started")
			}
			b := blocks[0]
			idx := b.index.(*sparseIndex)
			if partial {
				waitSections(t, idx)
			}
			names, err := b.Labels(ctx, "__name__")
			if err != nil || !slices.Equal(names, []string{"sample"}) || idx.sections.Load() != nil {
				t.Fatalf("sparse answer = %v, %v", names, err)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			<-stopped
			cache := idx.object.pages.sections
			if cache.remaining != cfg.IndexSectionsCacheBytes || len(cache.files) != 0 {
				t.Fatalf("failed fetch retained a reservation: %d bytes free, %d files", cache.remaining, len(cache.files))
			}
			for _, pattern := range []string{"*" + sectionsExt, ".sections-tmp-*"} {
				if paths, err := filepath.Glob(filepath.Join(cache.dir, pattern)); err != nil || len(paths) != 0 {
					t.Fatalf("incomplete cache files = %v, %v", paths, err)
				}
			}
		})
	}
}

func isSectionChecksum(header string) bool {
	var first, last int64
	_, err := fmt.Sscanf(header, "bytes=%d-%d", &first, &last)
	return err == nil && last-first == 3
}
