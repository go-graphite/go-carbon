package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
)

func TestVerifiedFrameCacheSharesMiss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := decodedFrameCache{byteCache: byteCache[blockKey, []byte]{budget: cacheEntryOverhead + dataBlockSize}}
		key := blockKey{frame: 1}
		want := make([]byte, dataBlockSize)
		release := make(chan struct{})
		var reads int
		read := func() ([]byte, error) {
			reads++
			<-release
			return want, nil
		}
		load := func(ctx context.Context) {
			raw, err := cache.verified(ctx, key, read)
			if err != nil || len(raw) != len(want) || &raw[0] != &want[0] {
				t.Error("load did not share the verified frame", err)
			}
		}
		go load(t.Context())
		synctest.Wait()
		go load(t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			if raw, err := cache.verified(ctx, key, read); raw != nil || !errors.Is(err, context.Canceled) {
				t.Error("cancelled waiter did not leave the shared load", err)
			}
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		close(release)
		synctest.Wait()
		load(t.Context())
		if reads != 1 {
			t.Errorf("decoded the same frame %d times, want 1", reads)
		}
		stats := cache.snapshot()
		if stats.bytes != cache.budget || stats.hits != 1 {
			t.Errorf("cache stats after warm read = %+v, want %d bytes and one hit", stats, cache.budget)
		}
	})
}

func openTestReader(t *testing.T, root string, options ReaderOptions) *Reader {
	t.Helper()
	r, err := OpenReaderWithOptions(t.Context(), root, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func TestSelectCacheEviction(t *testing.T) {
	root := t.TempDir()
	right := writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{20, 30}, []testSeries{
		{labels: []prom.Label{{Name: prom.NameLabel, Value: "gamma"}}, times: [][]int64{{21, 22}}},
	}, nil)
	for _, src := range []string{importFixture(t), right} {
		if _, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: src, Root: root, Tenant: testTenant, BatchSeries: 8, PartBytes: DefaultPartBytes,
		}); err != nil {
			t.Fatal(err)
		}
	}
	scan := openTestReader(t, root, ReaderOptions{})
	var largestFrame uint64
	for _, block := range scan.blocks {
		if len(block.parts) != 1 {
			t.Fatal("expected one cacheable part per block")
		}
		largestFrame = max(largestFrame, min(block.parts[0].desc.DataRawBytes, dataBlockSize))
	}
	options := ReaderOptions{
		PostingsCacheBytes: cacheEntryOverhead + rowRangeBytes,
		BlocksCacheBytes:   cacheEntryOverhead + int64(largestFrame),
	}
	indexed := openTestReader(t, root, options)
	alpha := prom.SelectRequest{Tenant: testTenant, Start: -10, End: -10}
	alpha.Matchers = []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "alpha"}}
	gamma := prom.SelectRequest{Tenant: testTenant, Start: 21, End: 22}
	gamma.Matchers = []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "gamma"}}
	fingerprint := func(r *Reader, req prom.SelectRequest) [sha256.Size]byte {
		t.Helper()
		rows, err := r.Select(t.Context(), req)
		if err != nil || len(rows) != 1 {
			t.Fatalf("select = %d rows, %v", len(rows), err)
		}
		h := sha256.New()
		if err := prom.WriteSelectResponse(t.Context(), h, rows); err != nil {
			t.Fatal(err)
		}
		return [sha256.Size]byte(h.Sum(nil))
	}
	wantAlpha, wantGamma := fingerprint(scan, alpha), fingerprint(scan, gamma)
	if got := fingerprint(indexed, alpha); got != wantAlpha {
		t.Fatalf("cold fingerprint = %x, want %x", got, wantAlpha)
	}
	compiled, err := alpha.CompileMatchers()
	if err != nil {
		t.Fatal(err)
	}
	part := &indexed.blocks[0].parts[0]
	alphaKey := postingsKey{part.index, matcherKey(compiled)}
	cache := &indexed.caches.postings
	blocksBefore := indexed.caches.blocks.snapshot()
	postingsBefore := cache.snapshot()
	if got := fingerprint(indexed, alpha); got != wantAlpha {
		t.Fatalf("warm fingerprint = %x, want %x", got, wantAlpha)
	}
	if indexed.caches.blocks.snapshot().hits <= blocksBefore.hits || cache.snapshot().hits <= postingsBefore.hits {
		t.Fatal("expected a frame and postings cache hit")
	}
	if got := fingerprint(indexed, gamma); got != wantGamma {
		t.Fatalf("second selector fingerprint = %x, want %x", got, wantGamma)
	}
	if _, ok := cache.get(alphaKey); ok {
		t.Fatal("second selector did not evict alpha postings")
	}
	blocksBefore = indexed.caches.blocks.snapshot()
	if got := fingerprint(indexed, alpha); got != wantAlpha {
		t.Fatalf("evicted fingerprint = %x, want %x", got, wantAlpha)
	}
	if indexed.caches.blocks.snapshot().misses <= blocksBefore.misses {
		t.Fatal("second selector did not evict alpha's frame")
	}
	if got := indexed.caches.blocks.snapshot().bytes; got > options.BlocksCacheBytes {
		t.Fatalf("decoded cache stores %d bytes over budget %d", got, options.BlocksCacheBytes)
	}
	if got := cache.snapshot().bytes; got > options.PostingsCacheBytes {
		t.Fatalf("postings cache stores %d bytes over budget %d", got, options.PostingsCacheBytes)
	}
}

func TestSelectIndexedLimitOrder(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	scan := openTestReader(t, root, ReaderOptions{})
	indexed := openTestReader(t, root, ReaderOptions{PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20})
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14}
	req.Matchers = []prom.Matcher{
		{Name: prom.NameLabel, Type: "=", Value: "temperature"},
		{Name: "room", Type: "!=", Value: "unused"},
	}
	check := func(r *Reader) {
		t.Helper()
		for _, test := range []struct {
			limits prom.QueryLimits
			reason string
		}{
			{prom.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 1, MaxSamples: 4}, prom.FetchedSeriesLimit},
			{prom.QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 1, MaxSamples: 4}, prom.FetchedChunksLimit},
			{prom.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 1, MaxSamples: 1}, prom.FetchedSamplesLimit},
		} {
			rows, err := r.SelectWithLimits(t.Context(), req, test.limits)
			var limit *prom.QueryLimitError
			if rows != nil || !errors.As(err, &limit) || limit.Reason != test.reason {
				t.Fatalf("limits %+v returned %v, %v, want %s", test.limits, rows, err, test.reason)
			}
		}
	}
	check(scan)
	check(indexed)
	if _, err := indexed.Select(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	slices.Reverse(req.Matchers)
	postingsBefore := indexed.caches.postings.snapshot()
	check(indexed)
	if indexed.caches.postings.snapshot().hits <= postingsBefore.hits {
		t.Fatal("reordered conjunction did not reuse cached postings")
	}
	req.Label = "room"
	want, err := scan.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := indexed.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("indexed label values = %v, %v, want %v", got, err, want)
	}
}

func TestSealedMatcherCacheSelectParity(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	options := ReaderOptions{PostingsCacheBytes: 4 << 20}
	control := openTestReader(t, root, options)
	control.caches.matchers.budget = 0
	cached := openTestReader(t, root, options)

	check := func(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) {
		t.Helper()
		selectWire := func(r *Reader) ([]byte, error) {
			rows, err := r.SelectWithLimits(ctx, req, limits)
			if err != nil {
				return nil, err
			}
			var wire bytes.Buffer
			err = prom.WriteSelectResponse(ctx, &wire, rows)
			return wire.Bytes(), err
		}
		want, wantErr := selectWire(control)
		got, gotErr := selectWire(cached)
		if !bytes.Equal(got, want) ||
			(wantErr == nil) != (gotErr == nil) ||
			(wantErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Fatalf("Select(%+v, %+v) = %x, %v; want %x, %v", req, limits, got, gotErr, want, wantErr)
		}
	}

	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14}
	metric := prom.Matcher{Name: prom.NameLabel, Type: "=", Value: "temperature"}
	for _, matcher := range []prom.Matcher{
		{Name: "room", Type: "=~", Value: "east|west"},
		{Name: "room", Type: "!~", Value: "east|west"},
		{Name: "room", Type: "=~", Value: ".*"},
		{Name: "room", Type: "=~", Value: "eas[t]"},
		{Name: "room", Type: "=~", Value: "eas{1}t"},
		{Name: "room", Type: "=~", Value: "("},
		{Name: "room", Type: "~", Value: "east"},
	} {
		req.Matchers = []prom.Matcher{metric, matcher}
		check(t.Context(), req, prom.QueryLimits{})
		check(t.Context(), req, prom.QueryLimits{})
		check(t.Context(), req, prom.QueryLimits{MaxFetchedSeries: 1, MaxSamples: 1})
	}
	req.Matchers = []prom.Matcher{metric, {Name: "room", Type: "=~", Value: ".*"}}
	req.Start = req.End + 1
	check(t.Context(), req, prom.QueryLimits{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(ctx, req, prom.QueryLimits{})

	stats := cached.caches.matchers.snapshot()
	if stats.hits < 6 || stats.bytes > cached.caches.matchers.budget || len(cached.caches.matchers.entries) != 3 {
		t.Fatalf("matcher cache stats = %+v, entries = %d", stats, len(cached.caches.matchers.entries))
	}
}
