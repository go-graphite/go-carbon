package prom

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteLimitsReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tenant.toml")
	put := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	length := 12
	put("[overrides.a]\nmax_metadata_length = 5\n")
	p, err := NewWriteLimitPolicy(WriteLimits{MaxMetadataLength: &length, MaxSeriesPerUser: 2}, path)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Snapshot().ForTenant("a"); got.MaxSeriesPerUser != 2 || *got.MaxMetadataLength != 5 || length != 12 {
		t.Fatalf("initial policy = %+v", got)
	}
	put("[overrides.a]\nmax_global_series_per_user = -1\n")
	if p.Reload() == nil || p.Snapshot().ForTenant("a").MaxSeriesPerUser != 2 {
		t.Fatal("invalid override became visible")
	}
	put("[overrides.a]\nmax_global_series_per_user = 0\n")
	if err := p.Reload(); err != nil {
		t.Fatal(err)
	}
	if p.Snapshot().ForTenant("a").SeriesLimited() || p.Snapshot().ForTenant("b").MaxSeriesPerUser != 2 {
		t.Fatal("valid override did not replace the old snapshot")
	}
}

// spec: A tenant write bucket with a 3-item burst rejects 4 items and admits 3 without waiting.
func TestPerfTenantWriteBucketBurst(t *testing.T) {
	now := time.Unix(100, 0)
	var bucket WriteBucket
	rate, burst := .1, 3
	limits := WriteLimits{IngestionRate: &rate, IngestionBurstSize: &burst}
	if err := bucket.Allow(limits, now, 4); err == nil || !strings.Contains(err.Error(), "burst size limit, set to 3, with 4 items") {
		t.Fatalf("burst rejection = %v", err)
	}
	if err := bucket.Allow(limits, now, 3); err != nil {
		t.Fatal(err)
	}
	rate, burst = 10, 5
	if err := bucket.Allow(limits, now.Add(2*time.Second), 1); err == nil || !strings.Contains(err.Error(), "set to 10 items/s") {
		t.Fatalf("rate rejection = %v", err)
	}
	if err := bucket.Allow(limits, now.Add(10*time.Second), 1); err != nil {
		t.Fatal(err)
	}
}

func TestWriteBucketExplicitZeroRate(t *testing.T) {
	now := time.Unix(100, 0)
	rate, burst := 0.0, 3
	limits := WriteLimits{IngestionRate: &rate, IngestionBurstSize: &burst}
	var bucket WriteBucket
	if err := bucket.Allow(limits, now, 3); err != nil {
		t.Fatal(err)
	}
	if err := bucket.Allow(limits, now.Add(time.Minute), 1); err == nil || !strings.Contains(err.Error(), "set to 0 items/s") {
		t.Fatalf("zero rate rejection = %v", err)
	}
	if err := bucket.Allow(WriteLimits{}, now.Add(2*time.Minute), 4); err != nil {
		t.Fatalf("unset policy must permit writes: %v", err)
	}
}

func TestWriteLimitsRetentionSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tenant.toml")
	put := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	put("[overrides.a]\ncompactor_blocks_retention_period = \"1d\"\n")
	p, err := NewWriteLimitPolicy(WriteLimits{}, path)
	if err != nil {
		t.Fatal(err)
	}
	first := p.BlockRetention()
	if first == nil || first("a") != 24*time.Hour || first("b") != 0 {
		t.Fatal("tenant retention or opt-out was lost")
	}
	put("[overrides.a]\ncompactor_blocks_retention_period = \"-1h\"\n")
	if p.Reload() == nil || p.BlockRetention()("a") != 24*time.Hour {
		t.Fatal("invalid retention changed the current policy")
	}
	put("[overrides.a]\ncompactor_blocks_retention_period = \"0\"\n")
	if err := p.Reload(); err != nil {
		t.Fatal(err)
	}
	if p.BlockRetention() != nil || first("a") != 24*time.Hour {
		t.Fatal("explicit zero should stop expiry without changing a pinned policy")
	}
}
