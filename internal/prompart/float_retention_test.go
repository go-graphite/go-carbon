package prompart

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/storage"
)

func TestFloatRetentionKeepsPinnedReader(t *testing.T) {
	id := v2part.PartID{1}
	dir := filepath.Join(t.TempDir(), "seal")
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		"expire": {{Name: string(prom.AppendValidatedName(nil, "expire", "metric", nil)), Data: []points.Point{{Timestamp: 1999, Value: 7}, {Timestamp: 2005, Value: 8}}}},
		"keep":   {{Name: string(prom.AppendValidatedName(nil, "keep", "metric", nil)), Data: []points.Point{{Timestamp: 1999, Value: 7}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	seal, err := PublishFloatSeal(t.Context(), dir, id, 1, 1, head, true)
	if err != nil {
		t.Fatal(err)
	}
	r := NewFloatReader(ReaderOptions{BlocksCacheBytes: 2 << 20, PostingsCacheBytes: 2 << 20})
	t.Cleanup(func() { _ = r.Close() })
	r.InstallFloatSeal(seal, 0)
	digest := seal.ManifestDigest()
	req := prom.SelectRequest{Tenant: "expire", Start: 1999, End: 1999,
		Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "metric"}}}
	for range 2 {
		if rows, err := r.Select(t.Context(), req); err != nil || len(rows) != 1 {
			t.Fatalf("warm select = %v, %v", rows, err)
		}
	}
	cacheBytes := r.caches.postings.snapshot().bytes
	if cacheBytes == 0 {
		t.Fatal("expected a warm postings cache")
	}

	period := func(tenant string) time.Duration {
		if tenant == "expire" {
			return time.Second
		}
		return 0
	}
	now := time.Unix(3, 0)
	plans, err := r.PlanFloatExpiry(now, period)
	if err != nil || len(plans) != 0 {
		t.Fatalf("exclusive source bound truncated to the cutoff second must survive: %v, %v", plans, err)
	}
	plans, err = r.PlanFloatExpiry(now.Add(time.Millisecond), period)
	gen := FloatGeneration{First: 1, Last: 1}
	if err != nil || len(plans) != 1 || len(plans[gen]) != 1 {
		t.Fatalf("expiry plan = %v, %v", plans, err)
	}
	part := plans[gen][0]

	snapshot, plan, err := r.pinSelect(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if snapshot != nil {
			r.mu.RUnlock()
		}
	}()
	reached := make(chan string, 2)
	visible := make(chan error, 1)
	go func() {
		expiry, _, err := CommitFloatExpiry(dir, id, gen, plans[gen], func(stage string) { reached <- stage })
		if err == nil {
			err = r.ExpireFloatParts(map[v2part.PartID]struct{}{part.ID: {}})
			err = errors.Join(err, expiry.Reclaim(dir, ""))
		}
		visible <- err
	}()
	for _, want := range []string{"staged", "committed"} {
		select {
		case stage := <-reached:
			if stage != want {
				t.Fatalf("stage %q, want %q", stage, want)
			}
		case err := <-visible:
			t.Fatalf("expiry ended before %s: %v", want, err)
		case <-time.After(2 * time.Second):
			t.Fatalf("expiry did not reach %s", want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, hex.EncodeToString(part.Digest[:]))); err != nil {
		t.Fatalf("pinned payload: %v", err)
	}
	if r.caches.postings.snapshot().bytes != cacheBytes {
		t.Fatal("expiry evicted a pinned cache")
	}
	var samples int
	err = r.visitPinnedSelect(t.Context(), req, snapshot, plan, &queryAccounting{}, func(sets []storage.SeriesSet, plan selectPlan, windows *publicprom.ReadWindows) error {
		rows, err := collectSelectRows(t.Context(), sets, req, false, windows)
		if len(rows) == 1 {
			samples = len(rows[0].Samples)
		}
		return err
	})
	if err != nil || samples != 1 {
		t.Fatalf("pinned select = %d, %v", samples, err)
	}
	r.mu.RUnlock()
	snapshot = nil
	if err := <-visible; err != nil {
		t.Fatal(err)
	}
	if r.caches.postings.snapshot().bytes != 0 || r.caches.blocks.snapshot().bytes != 0 {
		t.Fatal("expired part remains in the caches")
	}
	for _, labelsOnly := range []bool{false, true} {
		req.LabelsOnly = labelsOnly
		rows, err := r.Select(t.Context(), req)
		if err != nil || len(rows) != 0 {
			t.Fatalf("post-expiry select = %v, %v", rows, err)
		}
	}
	req.Tenant = "keep"
	if rows, err := r.Select(t.Context(), req); err != nil || len(rows) != 1 {
		t.Fatalf("unlimited tenant = %v, %v", rows, err)
	}

	reopened, err := OpenFloatSeal(t.Context(), dir, id, 1, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.ManifestDigest() != digest || reopened.BlockCount() != 1 {
		t.Fatalf("expiry changed the checkpoint seal identity or lost the survivor")
	}
	if err := os.WriteFile(filepath.Join(dir, floatExpiryFile), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFloatSeal(t.Context(), dir, id, 1, 1, false); !errors.Is(err, errFloatExpiry) {
		t.Fatalf("damaged expiry record accepted: %v", err)
	}
}
