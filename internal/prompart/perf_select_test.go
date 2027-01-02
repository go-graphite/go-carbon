package prompart

import (
	"errors"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
)

// spec: The sealed select fixture accepts limits of 3 series, 4 chunks and 9 samples but rejects reducing any one by 1.
func TestPerfSealedSelectLimits(t *testing.T) {
	reader, _ := discoveryFixture(t)
	request := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "temperature", Type: "="}}}
	limits := prom.QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 4, MaxSamples: 9}
	if rows, err := reader.SelectWithLimits(t.Context(), request, limits); err != nil || len(rows) != 3 {
		t.Fatalf("select at the limits returned %d rows: %v", len(rows), err)
	}
	for _, fixture := range []struct {
		limits prom.QueryLimits
		reason string
	}{
		{prom.QueryLimits{MaxFetchedSeries: 2, MaxFetchedChunks: 4, MaxSamples: 9}, prom.FetchedSeriesLimit},
		{prom.QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 3, MaxSamples: 9}, prom.FetchedChunksLimit},
		{prom.QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 4, MaxSamples: 8}, prom.FetchedSamplesLimit},
	} {
		rows, err := reader.SelectWithLimits(t.Context(), request, fixture.limits)
		var limit *prom.QueryLimitError
		if rows != nil || !errors.As(err, &limit) || limit.Reason != fixture.reason {
			t.Fatalf("select with %+v returned %d rows, error %v; want %s", fixture.limits, len(rows), err, fixture.reason)
		}
	}
}

// spec: The sealed read cache retains at most its configured byte budget, charging 320 bytes per resident entry in addition to payload.
func TestPerfSealedReadCacheResidency(t *testing.T) {
	cache := byteCache[string, []byte]{budget: 1024}
	value := make([]byte, 192)
	cache.put("old", value, int64(len(value)))
	cache.put("recent", value, int64(len(value)))
	if got := cache.snapshot().bytes; got != 1024 {
		t.Fatalf("2 entries used %d of 1024 bytes", got)
	}
	cache.put("new", value, int64(len(value)))
	cache.put("oversize", nil, 705)
	_, old := cache.get("old")
	_, recent := cache.get("recent")
	_, newest := cache.get("new")
	if got := cache.snapshot().bytes; got != 1024 || old || !recent || !newest {
		t.Fatalf("residency used %d bytes; retained old/recent/new: %t/%t/%t", got, old, recent, newest)
	}
}

// spec: A sealed read cache that shrinks from 257 entries to 1 also reduces its map high-water mark to 1.
func TestPerfSealedReadCacheMapShrink(t *testing.T) {
	const budget = 257 * 320
	cache := byteCache[int, struct{}]{budget: budget}
	for key := range 257 {
		cache.put(key, struct{}{}, 0)
	}
	if len(cache.entries) != 257 {
		t.Fatalf("fixture populated %d entries", len(cache.entries))
	}
	cache.put(257, struct{}{}, budget-320)
	if len(cache.entries) != 1 || cache.highWater != 1 {
		t.Fatalf("after eviction: %d entries, high-water mark %d", len(cache.entries), cache.highWater)
	}
}

// spec: A Prometheus sparse reader retains at least 16 MiB of recently read frames under a sequential scan while keeping total frame residency within 32 MiB.
func TestPerfSparseFrameCacheBudget(t *testing.T) {
	root, _ := importDiscoveryFixture(t)
	reader := openTestReader(t, root, ReaderOptions{SparseIndexMinAge: time.Hour})
	cache := reader.indexCache.sparseFrames
	frame := make([]byte, 32<<10)
	for number := range (40 << 20) / len(frame) {
		cache.put(blockKey{frame: uint64(number)}, frame, int64(len(frame)))
		if used := cache.snapshot().bytes; used > 32<<20 {
			t.Fatalf("sparse frame cache charged %d bytes, above 32 MiB", used)
		}
	}
	last := (40 << 20) / len(frame)
	for number := last - (16<<20)/len(frame); number < last; number++ {
		if _, ok := cache.get(blockKey{frame: uint64(number)}); !ok {
			t.Fatalf("sparse frame %d is missing from the most recent 16 MiB", number)
		}
	}
}
