package v2daemon

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/prometheus/client_golang/prometheus"
)

const compactTestPrefix = "compact-test"
const compactTestPointer = "prom-query-catalog-v1/" + compactTestPrefix + "/current"

func TestPrometheusCompactCatalogRestart(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	cfg.OutOfOrderWindow = time.Minute
	reg := prometheus.NewRegistry()
	var err error
	cfg.Metrics, err = prommetrics.NewOwner(reg)
	require(t, err)
	require(t, cfg.Metrics.EnableCompactCatalog(reg))
	var unblock, failNext atomic.Bool
	var committed atomic.Int32
	rejected := make(chan struct{}, 1)
	useCatalogJournalTestServer(t, objects, &cfg, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPut || r.URL.Path != "/archive/"+compactTestPointer {
				next.ServeHTTP(w, r)
				return
			}
			if !unblock.Load() || failNext.Swap(false) {
				journalObjectError(w, 403, "AccessDenied")
				select {
				case rejected <- struct{}{}:
				default:
				}
				return
			}
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)
			if rec.Code == http.StatusOK {
				committed.Add(1)
			}
			for key, values := range rec.Header() {
				w.Header()[key] = values
			}
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
		})
	})

	base := int64(archiveTestDay + 4)
	want := []archiveBitSample{{base - 1, math.Float64bits(1)}, {base, 1 << 63}, {base + 2, archiveTestStale},
		{base + 3, math.Float64bits(3)}, {base + 4, math.Float64bits(4)}}
	writeSeal := func(rows ...archiveBitSample) uint64 {
		t.Helper()
		p := openJournalTestStore(t, cfg)
		for _, sample := range rows {
			archiveTestWrite(t, p, sample.ts, sample.bits)
		}
		require(t, p.Close())
		return p.sealed
	}
	first := writeSeal(want[1], want[2])
	second := writeSeal(want[0], want[2]) // Late sample and an exact duplicate.

	fast := cfg
	fast.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond}
	p := openJournalTestStore(t, fast)
	select {
	case <-rejected:
	case <-time.After(2 * time.Second):
		t.Fatal("local archive never attempted compact publication")
	}
	catalogMetric(t, reg, "prom_s3_compact_catalog_frontier_lag", float64(second))
	archivePath := filepath.Join(p.archive.dir, promSequence("archive", second))
	sealPath := filepath.Join(p.parts, promSequence("seal", first))
	lookup := func(string) time.Duration { return time.Minute }
	now := time.UnixMilli(archiveTestDay).Add(48 * time.Hour)
	plan, err := p.reader.PlanFloatExpiry(now, lookup)
	require(t, err)
	if len(plan) == 0 {
		t.Fatal("retention did not consider the pending archive")
	}
	if result := p.expirePrometheus(t.Context(), now, lookup, nil); result.err != nil || len(result.retired) != 0 {
		t.Fatalf("unpublished archive expired: %+v", result)
	}
	entries, err := os.ReadDir(sealPath)
	require(t, err)
	if len(entries) < 2 {
		t.Fatal("unpublished archive lost its input payload")
	}
	catalogMetric(t, reg, "prom_s3_compact_catalog_publication_failures_total", 1)
	require(t, p.Close())
	if len(objects.snapshot()[compactTestPointer].data) != 0 {
		t.Fatal("compact catalog unexpectedly committed")
	}

	unblock.Store(true)
	p = openJournalTestStore(t, cfg)
	waitCompactCatalog(t, p, second)
	if committed.Load() != 1 {
		t.Fatalf("recovered archive committed %d times", committed.Load())
	}
	if _, err := os.Stat(filepath.Join(archivePath, "seal.json")); err != nil {
		t.Fatal(err)
	}
	require(t, p.Close())
	entries, err = os.ReadDir(sealPath)
	require(t, err)
	if len(entries) != 1 || entries[0].Name() != "seal.json" {
		t.Fatalf("published archive did not retire its input payload: %v", entries)
	}
	third := writeSeal(want[3])
	fourth := writeSeal(want[4])
	failNext.Store(true)
	fast.compactRetryDelay = time.Millisecond
	p = openJournalTestStore(t, fast)
	waitCompactCatalog(t, p, fourth)
	archiveTestRead(t, p, want...)
	catalogMetric(t, reg, "prom_s3_compact_catalog_frontier_lag", 0)
	catalogMetric(t, reg, "prom_s3_compact_catalog_publication_failures_total", 2)
	if committed.Load() != 2 || third <= second {
		t.Fatalf("expected two consecutive catalog commits, got %d", committed.Load())
	}
	_, err = p.blockPublication.publisher.PublishCatalogSeals(t.Context(), compactTestPrefix, p.id, fourth, p.journalLease)
	if err == nil || !strings.Contains(err.Error(), "publication mode") {
		t.Fatalf("per-seal append to compact catalog: %v", err)
	}
	require(t, p.Close())

	tail := archiveBitSample{base + 5, math.Float64bits(5)}
	writeSeal(tail)
	p = openJournalTestStore(t, cfg)
	if p.archive.compact.through.Load() != fourth || committed.Load() != 2 {
		t.Fatal("restart changed the committed compact frontier")
	}
	for _, withTail := range []bool{false, true} {
		read := cfg.BlockS3.Read
		read.CatalogPrefix = compactTestPrefix
		expected := want
		if withTail {
			expected = append(expected, tail)
		} else {
			read.BlockUploadsPrefix = ""
		}
		r, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
		require(t, err)
		req := prom.SelectRequest{Tenant: "one", Start: base - 1, End: base + 5}
		rows, err := r.Select(t.Context(), req)
		require(t, err)
		if len(rows) != 1 {
			t.Fatalf("tail=%t, rows=%d", withTail, len(rows))
		}
		var got []archiveBitSample
		for _, point := range rows[0].Samples {
			got = append(got, archiveBitSample{point.Timestamp, math.Float64bits(point.Value)})
		}
		if !reflect.DeepEqual(got, expected) {
			t.Fatalf("tail=%t, got %#v want %#v", withTail, got, expected)
		}
		req.Start, req.End, req.Label = base+1, base+1, "__name__"
		labels, err := r.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
		require(t, err)
		local, err := p.reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
		require(t, err)
		if !reflect.DeepEqual(labels, local) || !reflect.DeepEqual(labels, []string{"metric"}) {
			t.Fatalf("archive logical label bounds: remote %v, local %v", labels, local)
		}
		require(t, r.Close())
	}
}

func waitCompactCatalog(t *testing.T, p *PrometheusStore, want uint64) {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for p.archive.compact.through.Load() != want {
		select {
		case <-deadline.C:
			t.Fatalf("compact frontier = %d, want %d", p.archive.compact.through.Load(), want)
		case <-ticker.C:
		}
	}
}

func catalogMetric(t *testing.T, reg *prometheus.Registry, name string, want float64) {
	t.Helper()
	deadline := time.NewTimer(500 * time.Millisecond)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		families, err := reg.Gather()
		require(t, err)
		got := math.NaN()
		for _, f := range families {
			if f.GetName() == name {
				m := f.Metric[0]
				got = m.Gauge.GetValue() + m.Counter.GetValue()
				break
			}
		}
		if got == want {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("metric %s = %v, want %v", name, got, want)
		case <-ticker.C:
		}
	}
}

func TestPrometheusCompactCatalogRejectsDiscontinuousArchives(t *testing.T) {
	for _, test := range []struct {
		name                  string
		frontier, first, last uint64
	}{
		{"gap at genesis", 0, 3, 4},
		{"partial overlap", 2, 1, 4},
		{"gap after commit", 2, 4, 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			catalog := &promCompactCatalog{}
			catalog.through.Store(test.frontier)
			catalog.target.Store(test.last)
			p := &PrometheusStore{archive: promArchive{dir: dir, compact: catalog}}
			path := filepath.Join(dir, promSequence("archive", test.last))
			view, committed, err := prompart.PublishVerifiedFloatArchive(t.Context(), path, p.id, test.first, test.last, make([]prompart.FloatSeal, 2), []uint64{test.first, test.last}, false, nil)
			require(t, err)
			require(t, view.Close())
			if !committed {
				t.Fatal("archive did not commit")
			}
			err = p.publishCompletedArchives(t.Context())
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("after frontier %d", test.frontier)) {
				t.Fatalf("discontinuous archive: %v", err)
			}
			if catalog.through.Load() != test.frontier {
				t.Fatal("discontinuous archive changed remote frontier")
			}
		})
	}
}

func TestPrometheusCompactCatalogRejectsPerSealPrefix(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.BlockS3.CatalogPrefix = compactTestPrefix
	cfg.RemoteRetention = prompart.S3RetentionObserve
	useCatalogJournalTestServer(t, objects, &cfg)
	p := openJournalTestStore(t, cfg)
	require(t, appendJournalTestPoint(t, p, 1, math.Float64bits(1)))
	require(t, p.Close())
	if len(objects.snapshot()[compactTestPointer].data) == 0 {
		t.Fatal("per-seal catalog was not created")
	}

	cfg.BlockS3.CatalogPrefix = ""
	cfg.RemoteRetention = prompart.S3RetentionOff
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	if p, err := OpenPrometheusStore(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "publication mode") {
		if p != nil {
			require(t, p.Close())
		}
		t.Fatalf("opened existing per-seal prefix: %v", err)
	}
}

func TestPrometheusCompactCatalogRejectsIncompatibleStore(t *testing.T) {
	_, cfg := checkpointStoreTest(t)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	for name, incompatible := range map[string]func(*PrometheusConfig){
		"no archive":         func(c *PrometheusConfig) { c.Archive = nil },
		"no checkpoint":      func(c *PrometheusConfig) { c.IntakeCheckpointPrefix = "" },
		"no block publisher": func(c *PrometheusConfig) { c.BlockS3 = nil },
		"no journal":         func(c *PrometheusConfig) { c.JournalS3 = nil },
		"reclaim mode":       func(c *PrometheusConfig) { c.RemoteRetention = prompart.S3RetentionReclaim },
		"reclamation":        func(c *PrometheusConfig) { c.reclaim = &promRemoteReclaim{} },
		"managed with cache": func(c *PrometheusConfig) {
			c.WriterSealCacheBytes = 1
			c.RequireManagedCompact = true
		},
		"invalid prefix": func(c *PrometheusConfig) { c.CompactCatalogPrefix = "bad/scope" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := cfg
			incompatible(&bad)
			want := "compact-catalog-prefix"
			if bad.WriterSealCacheBytes > 0 {
				want = "writer-seal-cache-bytes"
			}
			if p, err := OpenPrometheusStore(t.Context(), bad); err == nil || !strings.Contains(err.Error(), want) {
				if p != nil {
					require(t, p.Close())
				}
				t.Fatalf("invalid store compact config: %v", err)
			}
		})
	}
}
