package v2daemon

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
)

func TestPrometheusRetentionRecovery(t *testing.T) {
	for _, mode := range []string{"replay", "checkpoint", "archive"} {
		t.Run(mode, func(t *testing.T) {
			cfg := archiveTestConfig(t.TempDir())
			cfg.RetireJournal = mode == "checkpoint"
			if mode != "archive" {
				cfg.Archive = nil
			}
			const day = int64(archiveTestDay)
			for i, timestamp := range []int64{day - 2, day - 1, day + 1001} {
				p := openArchiveTest(t, cfg)
				for _, tenant := range []string{"expire", "keep"} {
					name := string(prom.AppendValidatedName(nil, tenant, "metric", nil))
					batch := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: timestamp, Value: float64(i)}}}}
					if rejected, err := p.AppendPrometheus(t.Context(), tenant, batch); err != nil || rejected != nil {
						t.Fatalf("write: %v, %v", rejected, err)
					}
				}
				closeArchiveTest(t, p)
			}

			if mode == "archive" {
				cfg.Archive.Interval = 5 * time.Millisecond
				p := openArchiveTest(t, cfg)
				waitArchiveTestFile(t, filepath.Join(p.archive.dir, promSequence("archive", 6), "seal.json"))
				closeArchiveTest(t, p)
				cfg.Archive = nil
			}
			p := openArchiveTest(t, cfg)
			checkRetentionRows(t, p, "expire", 3)
			if p.limits.BlockRetention() != nil {
				t.Fatal("retention enabled by default")
			}

			lookup := func(tenant string) time.Duration {
				if tenant == "expire" {
					return time.Minute
				}
				return 0
			}
			// Keep the first two samples while their UTC-day source
			// boundary equals the cutoff. Advance 1ms to expire it.
			cutoff := time.UnixMilli(day).Add(time.Minute + time.Millisecond)
			plans, err := p.reader.PlanFloatExpiry(cutoff, lookup)
			if err != nil || len(plans) == 0 {
				t.Fatalf("plan = %v, %v", plans, err)
			}
			// Commit expiry records without updating the in-memory view or
			// unlinking payloads, as if the process stopped at that point.
			for gen, parts := range plans {
				dir, _ := p.expiryPaths(gen)
				if _, _, err := prompart.CommitFloatExpiry(dir, p.id, gen, parts, nil); err != nil {
					t.Fatal(err)
				}
			}
			checkRetentionRows(t, p, "expire", 3)
			closeArchiveTest(t, p)

			if mode == "replay" {
				// Force canonical journal replay across the expired seals.
				if err := os.Remove(filepath.Join(p.checkpointDir(2), promCheckpointName)); err != nil {
					t.Fatal(err)
				}
			}
			p = openArchiveTest(t, cfg)
			checkRetentionRows(t, p, "expire", 1)
			checkRetentionRows(t, p, "keep", 3)
			closeArchiveTest(t, p)
			for gen := range plans {
				dir, _ := p.expiryPaths(gen)
				for _, part := range plans[gen] {
					if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("%x", part.Digest))); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected payload reclamation, got %v", err)
					}
				}
			}
			if mode != "replay" {
				report, err := VerifyPrometheusCheckpoint(t.Context(), cfg.Path)
				if err != nil || report.Through != 6 || (mode == "checkpoint" && report.JournalRetired != 6) {
					t.Fatalf("checkpoint = %#v, %v", report, err)
				}
			}
		})
	}
}

func checkRetentionRows(t *testing.T, p *PrometheusStore, tenant string, want int) {
	t.Helper()
	rows, err := p.Reader().Select(t.Context(), prom.SelectRequest{Tenant: tenant,
		Start: archiveTestDay - 100, End: archiveTestDay + 2000,
		Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "metric"}},
	})
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != want {
		t.Fatalf("%s: rows=%v, error=%v, want %d samples", tenant, rows, err, want)
	}
}

func TestPrometheusRetentionMaintenance(t *testing.T) {
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour}
	p := openArchiveTest(t, cfg)
	archiveTestWrite(t, p, archiveTestDay-1, 0)
	closeArchiveTest(t, p)

	overrides := filepath.Join(t.TempDir(), "limits.toml")
	if err := os.WriteFile(overrides, []byte("[overrides.one]\ncompactor_blocks_retention_period = \"1d\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var err error
	cfg.Limits, err = prom.NewWriteLimitPolicy(prom.WriteLimits{}, overrides)
	if err != nil {
		t.Fatal(err)
	}
	committed, proceed, visible := make(chan struct{}), make(chan struct{}), make(chan struct{})
	cfg.retentionStage = func(stage string) {
		switch stage {
		case "committed":
			close(committed)
			<-proceed
		case "visible":
			close(visible)
		}
	}
	p = openArchiveTest(t, cfg)
	released := false
	defer func() {
		if !released {
			close(proceed)
		}
	}()
	select {
	case <-committed:
	case <-time.After(2 * time.Second):
		t.Fatal("retention did not commit on open")
	}
	checkRetentionRows(t, p, "one", 1)
	close(proceed)
	released = true
	select {
	case <-visible:
	case <-time.After(2 * time.Second):
		t.Fatal("retirement did not publish")
	}
	rows, err := p.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 0, End: archiveTestDay,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}, LabelsOnly: true})
	if err != nil || len(rows) != 0 {
		t.Fatalf("expired series discovery = %v, %v", rows, err)
	}
	closeArchiveTest(t, p)
}

func TestPrometheusRetentionWaitsForSealPublication(t *testing.T) {
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour}
	p := openArchiveTest(t, cfg)
	archiveTestWrite(t, p, archiveTestDay-1, 0)
	closeArchiveTest(t, p)

	p = openArchiveTest(t, cfg)
	defer closeArchiveTest(t, p)
	outbox := &promBlockPublication{}
	p.blockPublication = outbox
	defer func() { p.blockPublication = nil }()

	now := time.UnixMilli(archiveTestDay).Add(time.Hour)
	lookup := func(string) time.Duration { return time.Minute }
	pending := p.expirePrometheus(t.Context(), now, lookup, nil)
	if pending.err != nil || len(pending.retired) != 0 {
		t.Fatalf("unpublished seal expired: %+v", pending)
	}
	checkRetentionRows(t, p, "one", 1)

	outbox.through.Store(1)
	published := p.expirePrometheus(t.Context(), now, lookup, nil)
	if published.err != nil || len(published.retired) != 1 {
		t.Fatalf("published seal did not expire: %+v", published)
	}
}
