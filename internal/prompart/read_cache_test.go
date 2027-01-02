package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
)

// spec: Concurrent readers of the same verified Prometheus frame share 1 cache fill.
func TestPerfVerifiedFrameCacheSharesMiss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := blockKey{frame: 1}
		caches := newReader(ReaderOptions{BlocksCacheBytes: 32 << 20}).caches
		caches.shardLocal(maxLocalReadCacheShards)
		cache := caches.local.blocksFor(key)
		want := make([]byte, dataBlockSize)
		admission := &frameAdmission{}
		release := make(chan struct{})
		var reads int
		read := func(bool) ([]byte, error) {
			reads++
			<-release
			return want, nil
		}
		load := func(ctx context.Context) {
			raw, err := cache.verified(ctx, key, dataBlockSize, admission, read)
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
			if raw, err := cache.verified(ctx, key, dataBlockSize, admission, read); raw != nil || !errors.Is(err, context.Canceled) {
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
		if stats.bytes != cacheEntryOverhead+dataBlockSize || stats.hits != 1 {
			t.Errorf("cache stats after warm read = %+v, want %d bytes and one hit", stats, cacheEntryOverhead+dataBlockSize)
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

func TestSingleReadCachesMatchMaster(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	const budget = 4 << 20
	const charge = budget/2 - cacheEntryOverhead
	raw := make([]byte, charge)
	postingsKeyFor := func(n byte) postingsKey {
		return postingsKey{matchers: [sha256.Size]byte{n}}
	}

	for _, shards := range []int{0, 1} {
		t.Run(strconv.Itoa(shards), func(t *testing.T) {
			reader := openTestReader(t, root, ReaderOptions{
				PostingsCacheBytes: budget,
				BlocksCacheBytes:   budget,
				CacheShards:        shards,
			})
			caches := reader.caches
			if caches.local != nil {
				t.Fatal("expected the single-LRU path")
			}
			// Master used one byte cache and one verified-frame cache over
			// the entire budget, with no key routing.
			postings := byteCache[postingsKey, postingsResult]{budget: budget}
			frames := decodedFrameCache{byteCache: byteCache[blockKey, []byte]{budget: budget}}
			for i, step := range []struct {
				key    byte
				insert bool
				hit    bool
				bytes  int64
			}{
				{1, true, false, budget / 2},
				{2, true, false, budget},
				{1, false, true, budget}, // Promote 1 so the next insert evicts 2.
				{3, true, false, budget},
				{2, false, false, budget},
				{1, false, true, budget},
				{3, false, true, budget},
			} {
				pk, bk := postingsKeyFor(step.key), blockKey{frame: uint64(step.key)}
				cache := caches.postingsFor(pk)
				if step.insert {
					result := postingsResult{ranges: []rowRange{{uint32(step.key), uint32(step.key) + 1}}}
					postings.put(pk, result, charge)
					cache.put(pk, result, charge)
					load := func(bool) ([]byte, error) { return raw, nil }
					want, wantErr := frames.verified(t.Context(), bk, charge, nil, load)
					got, err := caches.blocks.verified(t.Context(), bk, charge, nil, load)
					if err != wantErr || !bytes.Equal(got, want) {
						t.Fatalf("step %d: verified frame differs from master", i)
					}
				} else {
					want, wantHit := postings.get(pk)
					got, hit := cache.get(pk)
					if hit != wantHit || hit != step.hit || !slices.Equal(got.ranges, want.ranges) {
						t.Fatalf("step %d: postings = %v, hit %v, want %v, hit %v", i, got.ranges, hit, want.ranges, step.hit)
					}
					wantRaw, wantHit := frames.get(bk)
					gotRaw, hit := caches.blocks.get(bk)
					if hit != wantHit || hit != step.hit || !bytes.Equal(gotRaw, wantRaw) {
						t.Fatalf("step %d: frame hit = %v, want %v", i, hit, step.hit)
					}
				}
				if got, want := cache.snapshot(), postings.snapshot(); got != want || got.bytes != step.bytes {
					t.Fatalf("step %d: postings stats = %+v, want %+v (%d bytes)", i, got, want, step.bytes)
				}
				if got, want := caches.blocks.snapshot(), frames.snapshot(); got != want || got.bytes != step.bytes {
					t.Fatalf("step %d: frame stats = %+v, want %+v (%d bytes)", i, got, want, step.bytes)
				}
			}
		})
	}
}

// spec: Prometheus local caches shard when requested and there is room for at least 2 MiB per shard, without exceeding the requested count or the total budget.
func TestPerfLocalReadCacheShardCounts(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	check := func(name string, shards []int64, budget, unsharded int64, requested int) {
		t.Helper()
		const minShardBytes = 2 << 20
		if requested < 2 || budget < 2*minShardBytes {
			if len(shards) != 0 || unsharded != budget {
				t.Fatalf("%s budget %d should stay unsharded: %v and %d unsharded bytes", name, budget, shards, unsharded)
			}
			return
		}
		if len(shards) < 2 || len(shards) > requested {
			t.Fatalf("%s uses %d shards of %d requested for %d bytes", name, len(shards), requested, budget)
		}
		var total int64
		for _, charge := range shards {
			if charge < minShardBytes {
				t.Fatalf("%s shard budget %d bytes is below 2 MiB", name, charge)
			}
			total += charge
		}
		if total != budget {
			t.Fatalf("%s shard budget sums to %d bytes, want %d", name, total, budget)
		}
	}
	for _, fixture := range []struct {
		requested   int
		blocksBytes int64
	}{{1, 32 << 20}, {2, 32 << 20}, {7, 6 << 20}, {16, (4 << 20) - 1}, {16, 0}} {
		const postingsBytes = (32 << 20) + 7
		reader := openTestReader(t, root, ReaderOptions{
			PostingsCacheBytes: postingsBytes,
			BlocksCacheBytes:   fixture.blocksBytes,
			CacheShards:        fixture.requested,
		})
		caches := reader.caches
		var postings, frames []int64
		if caches.local != nil {
			for index := range caches.local.postings {
				postings = append(postings, caches.local.postings[index].budget)
			}
			for index := range caches.local.blocks {
				frames = append(frames, caches.local.blocks[index].budget)
			}
		}
		check("postings", postings, postingsBytes, caches.postings.budget, fixture.requested)
		check("decoded frames", frames, fixture.blocksBytes, caches.blocks.budget, fixture.requested)
	}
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

func TestShardedReadCacheSelectParity(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	budget := int64(32<<20 + 7)
	options := ReaderOptions{PostingsCacheBytes: budget, BlocksCacheBytes: budget}
	control := openTestReader(t, root, options)
	options.CacheShards = maxLocalReadCacheShards
	options.SelectWorkers = 4
	candidate := openTestReader(t, root, options)

	shards := candidate.caches.local.postings
	var total int64
	for i := range shards {
		total += shards[i].budget
	}
	if len(shards) != maxLocalReadCacheShards || total != budget {
		t.Fatalf("%d shards have %d bytes, want %d shards and %d bytes",
			len(shards), total, maxLocalReadCacheShards, budget)
	}

	selectWire := func(t *testing.T, r *Reader, req prom.SelectRequest) []byte {
		t.Helper()
		rows, err := r.Select(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		var wire bytes.Buffer
		if err := prom.WriteSelectResponse(t.Context(), &wire, rows); err != nil {
			t.Fatal(err)
		}
		return wire.Bytes()
	}

	t.Run("concurrent", func(t *testing.T) {
		for _, room := range []string{"east", "west", "east|west", ".*", "^$"} {
			req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14, Matchers: []prom.Matcher{
				{Name: prom.NameLabel, Type: "=", Value: "temperature"},
				{Name: "room", Type: "=~", Value: room},
			}}
			want := selectWire(t, control, req)
			t.Run(room, func(t *testing.T) {
				t.Parallel()
				for range 2 {
					if got := selectWire(t, candidate, req); !bytes.Equal(got, want) {
						t.Fatalf("cached response = %x, want %x", got, want)
					}
				}
			})
		}
	})
	var postings, frames cacheStats
	for i := range candidate.caches.local.postings {
		stats := candidate.caches.local.postings[i].snapshot()
		postings.hits += stats.hits
		postings.bytes += stats.bytes
	}
	for i := range candidate.caches.local.blocks {
		stats := candidate.caches.local.blocks[i].snapshot()
		frames.hits += stats.hits
		frames.bytes += stats.bytes
	}
	for name, stats := range map[string]cacheStats{"postings": postings, "frames": frames} {
		if stats.hits == 0 || stats.bytes > budget {
			t.Fatalf("unexpected %s cache stats: %+v", name, stats)
		}
	}
}

func TestShardedFrameCacheByteBudget(t *testing.T) {
	const budget = 32<<20 + 7
	caches := newReader(ReaderOptions{BlocksCacheBytes: budget}).caches
	caches.shardLocal(maxLocalReadCacheShards)
	cache := caches.local
	used := make(map[*decodedFrameCache]int)
	first := make(map[*decodedFrameCache]blockKey)
	raw := make([]byte, dataBlockSize)
	for n := uint64(0); ; n++ {
		if n == 32768 {
			t.Fatal("could not exercise eviction on every shard")
		}
		key := blockKey{frame: n}
		shard := cache.blocksFor(key)
		if used[shard] == 0 {
			first[shard] = key
		}
		used[shard]++
		shard.put(key, raw, dataBlockSize)
		if len(used) == maxLocalReadCacheShards {
			full := true
			for sh, count := range used {
				if int64(count) <= sh.budget/(dataBlockSize+cacheEntryOverhead) {
					full = false
					break
				}
			}
			if full {
				break
			}
		}
	}
	const frameBytes = dataBlockSize + cacheEntryOverhead
	var totalBudget int64
	for i := range cache.blocks {
		shard := &cache.blocks[i]
		totalBudget += shard.budget
		if _, ok := shard.get(first[shard]); ok {
			t.Fatal("least recently used frame survived eviction")
		}
		if got, want := shard.snapshot().bytes, shard.budget/frameBytes*frameBytes; got != want {
			t.Fatalf("shard %d stores %d bytes, want %d", i, got, want)
		}
	}
	if totalBudget != budget {
		t.Fatalf("total shard budget = %d, want %d", totalBudget, budget)
	}
}

func TestOversizedPostingsKeepRowOrder(t *testing.T) {
	builder := newQueryIndexBuilder()
	for _, metric := range []string{"match", "skip", "match", "skip", "match"} {
		if err := builder.add(labels.FromStrings(prom.NameLabel, metric)); err != nil {
			t.Fatal(err)
		}
	}
	part := sealedPart{index: &builder.index, runs: make([]run, 5)}
	plan := selectPlan{matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, prom.NameLabel, "match")}}
	caches := newReader(ReaderOptions{PostingsCacheBytes: cacheEntryOverhead + rowRangeBytes}).caches
	caches.shardLocal(maxLocalReadCacheShards)
	if caches.local != nil {
		t.Fatal("a small postings budget should keep one LRU")
	}
	visit := func(caches *readCaches) []int {
		var got []int
		err := part.visitMatchingRows(t.Context(), plan, nil, caches, func(row int, _ run) error {
			got = append(got, row)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := visit(nil)
	if !slices.Equal(want, []int{0, 2, 4}) || !slices.Equal(visit(caches), want) || !slices.Equal(visit(caches), want) {
		t.Fatalf("unexpected ordered fallback, control rows = %v", want)
	}
	if stats := caches.postings.snapshot(); stats.misses != 2 || stats.bytes != 0 {
		t.Fatalf("oversized postings were cached: %+v", stats)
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

// spec: The Prometheus sealed matcher cache serves at least 6 hits from 3 cached entries in the repeated-matcher workload.
func TestPerfSealedMatcherCacheSelectParity(t *testing.T) {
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

// spec: A 4-frame Prometheus decoded cache keeps 3 reused frames after a scan of 16 one-time frames.
func TestPerfLocalDecodedFrameCacheProtectsReusedFrames(t *testing.T) {
	const frameBytes = dataBlockSize + cacheEntryOverhead
	cache := &decodedFrameCache{byteCache: byteCache[blockKey, []byte]{
		budget: 4 * frameBytes, protectedBudget: 3 * frameBytes,
	}}
	load := func(frame uint64) []byte {
		t.Helper()
		got, err := cache.verified(t.Context(), blockKey{frame: frame}, dataBlockSize, nil, func(bool) ([]byte, error) {
			raw := make([]byte, dataBlockSize)
			raw[0] = byte(frame)
			return raw, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	for frame := range uint64(4) {
		load(frame)
		if got := load(frame); got[0] != byte(frame) {
			t.Fatalf("frame %d returned the wrong cached copy", frame)
		}
	}
	// The fourth repeat demotes frame zero. A sequence of one-time
	// reads can replace each other without displacing frames 1 to 3.
	for frame := uint64(4); frame < 20; frame++ {
		load(frame)
	}
	if _, ok := cache.get(blockKey{frame: 0}); ok {
		t.Fatal("oldest protected frame was not demoted and evicted")
	}
	for frame := uint64(1); frame < 4; frame++ {
		if got, ok := cache.get(blockKey{frame: frame}); !ok || got[0] != byte(frame) {
			t.Fatalf("scan displaced reused frame %d", frame)
		}
	}
	if got := cache.snapshot(); got.bytes != cache.budget || cache.protectedBytes != cache.protectedBudget {
		t.Fatalf("cache bytes %+v, protected %d", got, cache.protectedBytes)
	}

	caches := &readCaches{}
	caches.blocks.budget = 16<<20 + 7
	caches.blocks.protectedBudget = caches.blocks.budget / 4 * 3
	caches.shardLocal(4)
	for i := range caches.local.blocks {
		shard := &caches.local.blocks[i]
		if shard.protectedBudget != shard.budget/4*3 {
			t.Fatalf("shard of %d bytes protects %d bytes", shard.budget, shard.protectedBudget)
		}
	}
}

// spec: A Prometheus Select with room for 1 new decoded frame caches only 1 new frame across both shards.
func TestPerfLocalFrameCacheBoundsScanReplacement(t *testing.T) {
	const charge = dataBlockSize + cacheEntryOverhead
	caches := [2]decodedFrameCache{}
	admission := &frameAdmission{}
	admission.remaining.Store(charge)
	scratch := make([]byte, dataBlockSize)
	load := func(cache *decodedFrameCache, frame uint64, shouldOwn bool) {
		t.Helper()
		raw, err := cache.verified(t.Context(), blockKey{frame: frame}, dataBlockSize, admission, func(owned bool) ([]byte, error) {
			if owned != shouldOwn {
				t.Errorf("frame %d owned=%v, want %v", frame, owned, shouldOwn)
			}
			dst := scratch
			if owned {
				dst = make([]byte, dataBlockSize)
			}
			dst[0] = byte(frame)
			return dst, nil
		})
		if err != nil || len(raw) != dataBlockSize || raw[0] != byte(frame) {
			t.Fatalf("frame %d returned the wrong data: %v", frame, err)
		}
	}
	for i := range caches {
		caches[i].budget = 2 * charge
		load(&caches[i], 1, true)
		load(&caches[i], 2, true)
	}
	load(&caches[0], 3, true)
	for frame := uint64(4); frame < 20; frame++ {
		load(&caches[0], frame, false)
		load(&caches[1], frame, false)
	}
	for i, frame := range []uint64{3, 1} {
		raw, ok := caches[i].get(blockKey{frame: frame})
		if !ok || raw[0] != byte(frame) || caches[i].snapshot().bytes != 2*charge {
			t.Fatalf("scan displaced retained frame %d or exceeded the budget", frame)
		}
	}
}
