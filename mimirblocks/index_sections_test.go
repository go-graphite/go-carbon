package mimirblocks

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func TestIndexSectionsCache(t *testing.T) {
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
		if (b.index.(*sparseIndex).sections != nil) != sidecar {
			t.Fatalf("index sections present = %t, want %t", !sidecar, sidecar)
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
