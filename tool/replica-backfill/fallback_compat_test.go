package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// serveFixtureWrites lets the receiver finish consuming the fixture before
// serving a confirmation read, independently of goroutine scheduling.
func serveFixtureWrites(t *testing.T, local *fakeServer, want int) (*fakeIngest, string) {
	t.Helper()
	in := newIngest(t, local.set)
	before := len(local.renders())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/render/" && len(local.renders()) > before {
			for len(in.got()) < want {
				select {
				case <-in.wake:
				case <-r.Context().Done():
					return
				}
			}
		}
		local.serve(w, r)
	}))
	t.Cleanup(srv.Close)
	return in, srv.URL
}

func TestDefaultReplicaFallbackMatchesParent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	reportHash, writeHash := sha256.New(), sha256.New()
	for _, seed := range []uint64{37, 1989} {
		rng := rand.New(rand.NewPCG(seed, 0))
		local, a, b, c := newFake(t), newFake(t), newFake(t), newFake(t)
		if seed == 37 {
			b.step = step / 2
		}
		for i := range 24 {
			name := fmt.Sprintf("fixture.%02d", i)
			local.set(name, base-step, 1)
			for slot := range 11 {
				ts := int64(base + slot*step)
				if i%6 == 0 || rng.IntN(2) == 0 {
					local.set(name, ts, float64(rng.IntN(100)))
				}
				for _, donor := range []*fakeServer{a, b, c} {
					if rng.IntN(3) == 0 {
						donor.set(name, ts, float64(rng.IntN(100)))
					}
				}
			}
		}
		o := testOptions(local, "", a, b, c)
		o.workers, o.dryRun = 1, true
		now := time.Unix(base+3600, 0)
		dry, err := run(ctx, o, now)
		if err != nil {
			t.Fatal(err)
		}
		in, localURL := serveFixtureWrites(t, local, int(dry.Metrics["fillable_points"]))
		o.local, o.ingest, o.dryRun = localURL, in.ln.Addr().String(), false
		written, err := run(ctx, o, now)
		if err != nil {
			t.Fatal(err)
		}

		for _, r := range []report{dry, written} {
			// Elapsed time and ephemeral listener addresses vary by run.
			r.Seconds = 0
			for i, url := range o.replicas {
				r.Replicas[fmt.Sprintf("replica-%d", i+1)] = r.Replicas[url]
				delete(r.Replicas, url)
			}
			if err := json.NewEncoder(reportHash).Encode(r); err != nil {
				t.Fatal(err)
			}
		}
		// The requests are compared along with the report's request counters.
		for _, f := range []*fakeServer{local, a, b, c} {
			if err := json.NewEncoder(reportHash).Encode(f.renders()); err != nil {
				t.Fatal(err)
			}
		}
		in.mu.Lock()
		lines := slices.Clone(in.lines)
		in.mu.Unlock()
		if len(lines) == 0 || int64(len(lines)) != dry.Metrics["fillable_points"] {
			t.Fatalf("seed %d: got %d plaintext points with %d fillable", seed, len(lines), dry.Metrics["fillable_points"])
		}
		fmt.Fprintln(writeHash, strings.Join(lines, "\n"))
	}
	// Captured by running these fixtures against the parent (30d5800138bd).
	const wantReport = "58ffe521ba83c9b1d85e87e9f75490b102ed49da5fc95c6d36735931bd0b559b"
	const wantWrite = "6f5a8e2f193ec0eb7b9c3df751ba194cc9c0d237a8f197f6a90f6273bb63ffac"
	if got := fmt.Sprintf("%x", reportHash.Sum(nil)); got != wantReport {
		t.Errorf("report and request SHA-256 %s, want parent %s", got, wantReport)
	}
	if got := fmt.Sprintf("%x", writeHash.Sum(nil)); got != wantWrite {
		t.Errorf("plaintext SHA-256 %s, want parent %s", got, wantWrite)
	}
}
