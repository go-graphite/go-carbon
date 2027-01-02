package v2daemon

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

func installStartupCatalogFence(t *testing.T, objects *journalObjectTestServer, key string, remaining time.Duration) {
	t.Helper()
	now := objects.retentionTime()
	until, err := json.Marshal(now.Add(remaining))
	require(t, err)
	raw := []byte(`{"Revision":"interrupted","Seals":"blocks","Floor":{"Root":"","Floors":null},"Holds":null,"Fence":"interrupted","FenceUntil":` + string(until) + `}`)
	object := fullTestObject(raw)
	object.modified = now
	objects.replaceCatalogTestObject(key, object)
}

func TestPrometheusCatalogFenceStartup(t *testing.T) {
	t.Parallel()
	source, seed, _ := compactReclaimFixture(t, 2, false)
	baseline := seed
	baseline.reclaim = nil
	baseline.CompactCatalogPrefix = ""
	p := openJournalTestStore(t, baseline)
	want := retirementReplies(t, p.Reader())
	require(t, p.Close())
	snapshot, now := source.snapshot(), source.retentionTime()

	for _, name := range []string{"primary", "mirror", "beyond-bound", "fenced-again", "stop"} {
		t.Run(name, func(t *testing.T) {
			// Restore the bucket and clock for each cold start. Keep the
			// endpoint because the checkpoint scope includes its address.
			source.mu.Lock()
			source.objects, source.serverTime = maps.Clone(snapshot), now
			source.mu.Unlock()
			cfg := seed
			journal, blocks, reclaim := *seed.JournalS3, *seed.BlockS3, *seed.reclaim
			cfg.JournalS3, cfg.BlockS3, cfg.reclaim = &journal, &blocks, &reclaim

			const requestTimeout = 5 * time.Second
			const remaining = 8 * time.Second
			cfg.BlockS3.Read.RequestTimeout = requestTimeout
			cfg.JournalS3.RequireExisting = true
			cfg.Path = t.TempDir()
			source.advanceRetentionTime(requestTimeout + time.Second)
			objects, key := source, compactLooseRegistry
			if name == "mirror" {
				mirror, read := compactLooseMirror(t, source, &cfg)
				objects = mirror
				key = "prom-query-catalog-v1/" + read.CatalogPrefix + "/retention"
			}
			hold := remaining
			if name == "beyond-bound" {
				hold = 42 * time.Second
			}
			installStartupCatalogFence(t, objects, key, hold)

			waiting := make(chan struct{})
			var waits []time.Duration
			cfg.waitCatalogFence = func(ctx context.Context, delay time.Duration) error {
				waits = append(waits, delay)
				if name == "stop" {
					close(waiting)
					return waitPrometheusCatalogFence(ctx, delay)
				}
				source.advanceRetentionTime(delay)
				if objects != source {
					objects.advanceRetentionTime(delay)
				}
				if name == "fenced-again" {
					installStartupCatalogFence(t, objects, key, remaining)
				}
				return nil
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if name == "stop" {
				stopped := make(chan error, 1)
				go func() {
					p, err := OpenPrometheusStore(ctx, cfg)
					if p != nil {
						err = errors.Join(err, p.Close())
					}
					stopped <- err
				}()
				select {
				case <-waiting:
					cancel()
				case err := <-stopped:
					t.Fatalf("startup finished before waiting for a stop: %v", err)
				}
				if err := <-stopped; !errors.Is(err, context.Canceled) {
					t.Fatalf("stopped startup returned %v", err)
				}
				lock, err := v2root.Acquire(cfg.Path)
				require(t, err)
				require(t, v2root.Release(lock))
			} else {
				p, err := OpenPrometheusStore(ctx, cfg)
				if p != nil {
					defer func() { require(t, p.Close()) }()
				}
				if name == "beyond-bound" || name == "fenced-again" {
					if !errors.Is(err, prompart.ErrS3CatalogCoverage) {
						t.Fatalf("startup returned %v, want catalog coverage refusal", err)
					}
				} else {
					require(t, err)
					if got := retirementReplies(t, p.Reader()); !slices.Equal(got, want) {
						t.Fatal("startup changed acknowledged samples or query statuses")
					}
				}
			}

			var wantWaits []time.Duration
			if name != "beyond-bound" {
				wantWaits = []time.Duration{remaining + time.Second}
			}
			if !slices.Equal(waits, wantWaits) {
				t.Fatalf("startup waited %v, want %v", waits, wantWaits)
			}
		})
	}
}

// spec: A 41-second startup wait for the catalog fence expires exactly at its deadline.
func TestPerfCatalogFenceTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = 41 * time.Second
		start := time.Now()
		require(t, waitPrometheusCatalogFence(t.Context(), delay))
		if elapsed := time.Since(start); elapsed != delay {
			t.Fatalf("fence timer elapsed %s, want %s", elapsed, delay)
		}
	})
}
