package downsize

import (
	"context"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// TestSyncScanEndToEndTwoStores runs the live scan client against two
// in-process stores and compares it with today's per-name digest calls.
func TestSyncScanEndToEndTwoStores(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	target, donor := localStore(t), localStore(t)
	const count, points = 160, 48
	names := make([]string, count)
	for i := range count {
		names[i] = fmt.Sprintf("scan.e2e.%04d", i)
		for _, s := range []*store.Store{target, donor} {
			if _, err := s.Create(ctx, store.MetricConfig{Name: names[i], Retentions: []store.Retention{{Step: 60, Count: 1440}}, AggregationMethod: store.Average}); err != nil {
				t.Fatal(err)
			}
			batch := make([]store.Point, 0, points)
			for p := range points {
				ts := (testMetricNow/60 - int64(points-p)) * 60
				if s == target && i == 77 && p == 20 {
					continue // one missing target point
				}
				batch = append(batch, store.Point{Timestamp: ts, Value: float64(i*points + p)})
			}
			if err := s.UpdateMany(ctx, names[i], batch); err != nil {
				t.Fatal(err)
			}
		}
	}
	targetURL := httptest.NewServer(localService(t, target))
	defer targetURL.Close()
	donorURL := httptest.NewServer(localService(t, donor))
	defer donorURL.Close()
	b := newSyncLiveBackend(syncLiveOptions{})
	for _, u := range []string{targetURL.URL, donorURL.URL} {
		if ok, err := b.ScanCapable(ctx, u); err != nil || !ok {
			t.Fatalf("%s capability %v %v", u, ok, err)
		}
	}
	from, until := (testMetricNow/60-points)*60, testMetricNow/60*60
	buckets := count / syncScanNamesPerBucket
	started := time.Now()
	reqs := syncScanRequest{Mode: syncScanMode, Names: names, From: from, Until: until, Buckets: buckets, Seed: 7, Lane2: true}
	tr, err := b.ScanDigest(ctx, targetURL.URL, reqs)
	if err != nil {
		t.Fatal(err)
	}
	dr, err := b.ScanDigest(ctx, donorURL.URL, reqs)
	if err != nil {
		t.Fatal(err)
	}
	scanSeconds := time.Since(started).Seconds()
	var dirty []int
	for id := range buckets {
		if tr.Buckets[id] != dr.Buckets[id] {
			dirty = append(dirty, id)
		}
	}
	want := int(store.NameHash(7, names[77]) % uint64(buckets))
	if len(dirty) != 1 || dirty[0] != want || tr.Calls != 1 || dr.Calls != 1 {
		t.Fatalf("dirty buckets %v (want [%d]), calls %d/%d", dirty, want, tr.Calls, dr.Calls)
	}
	var drill []string
	for _, n := range names {
		if int(store.NameHash(7, n)%uint64(buckets)) == want {
			drill = append(drill, n)
		}
	}
	// Dirty buckets use the reference digest, avoiding another scan of the
	// same serving archives before falling back to point comparison.
	tn, err := b.Digest(ctx, targetURL.URL, drill, from, until)
	if err != nil {
		t.Fatal(err)
	}
	dn, err := b.Digest(ctx, donorURL.URL, drill, from, until)
	if err != nil {
		t.Fatal(err)
	}
	var mismatched []string
	for _, n := range drill {
		if !slices.Equal(tn[n], dn[n]) {
			mismatched = append(mismatched, n)
		}
	}
	if len(mismatched) != 1 || mismatched[0] != names[77] {
		t.Fatalf("drill-down mismatches %v, want %s", mismatched, names[77])
	}
	// Today's path: per-name window digests in 500-name batches, both stores.
	started = time.Now()
	for lo := 0; lo < count; lo += 500 {
		batch := names[lo:min(lo+500, count)]
		for _, u := range []string{targetURL.URL, donorURL.URL} {
			if _, err := b.Digest(ctx, u, batch, from, until); err != nil {
				t.Fatal(err)
			}
		}
	}
	digestSeconds := time.Since(started).Seconds()
	t.Logf("e2e %d names x %d points: scan %.0f names/s (2 calls), per-name digest %.0f names/s (%d calls)", count, points, count/scanSeconds, count/digestSeconds, 2*((count+499)/500))
}
