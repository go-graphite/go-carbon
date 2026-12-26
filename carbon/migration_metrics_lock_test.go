package carbon

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestMigrationMetricsScrapeDoesNotWaitForShard(t *testing.T) {
	for _, query := range []string{"", "?name[]=cache_points"} {
		t.Run(query, func(t *testing.T) {
			core := cache.New()
			core.Add(points.OnePoint("scrape.locked", 1, 1))
			locked, release, writerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			core.SetThrottle(func(*points.Points, bool) bool {
				close(locked)
				<-release // Throttles run with the shard write lock held.
				return false
			})
			go func() {
				defer close(writerDone)
				core.AddPoint([]byte("scrape.locked"), 2, 2)
			}()
			<-locked
			unlock := sync.OnceFunc(func() { close(release); <-writerDone })
			defer unlock()

			registry := prometheus.NewRegistry()
			registry.MustRegister(newMigrationCollector(&App{Cache: core}))
			handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
			response := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				defer close(done)
				handler.ServeHTTP(response, httptest.NewRequest("GET", "/metrics"+query, nil))
			}()
			select {
			case <-done:
				if response.Code != 200 || !strings.Contains(response.Body.String(), "cache_points 1\n") {
					t.Fatalf("scrape status %d: %s", response.Code, response.Body.String())
				}
			case <-time.After(time.Second):
				// Release the writer and join both goroutines even on the old path.
				unlock()
				<-done
				t.Fatal("metrics scrape waited for a cache shard write lock")
			}
		})
	}
}

// Startup holds the lifecycle write lock across storage/checkpoint recovery.
// The actual HTTP handler must still complete, including startup telemetry.
func TestMigrationMetricsScrapeDuringStartup(t *testing.T) {
	path, cfg := newSharedAppConfig(t, defaultSharedTestSchema)
	cfg.Prometheus.Enabled = true
	cfg.Buckyd.Enabled = false
	writeSharedConfig(t, path, cfg)
	reg := prometheus.NewPedanticRegistry()
	app := New(path)
	app.PromRegisterer = reg
	if err := app.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()

	capture := &startupInput{sealed: make(chan struct{})}
	capture.size.Store(123)
	app.startupCaptureState.Store(capture)

	locked, release, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		app.Lock()
		close(locked)
		<-release
		app.Unlock()
		close(stopped)
	}()
	<-locked
	unlock := sync.OnceFunc(func() { close(release); <-stopped })
	defer unlock()

	handler := promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
	for range 8 {
		response := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			handler.ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		}()
		select {
		case <-done:
			if response.Code != http.StatusOK {
				t.Fatalf("scrape status %d: %s", response.Code, response.Body.String())
			}
			for _, line := range []string{
				"startup_capture_bytes 123\n",
				"pebble_write_stalls_total ",
				"cache_overflow_dropped_points_total ",
				"pebble_compactions_total{",
				"pebble_flush_bytes_total ",
				"store_metadata_cache_bytes ",
				"persister_pebble_write_failures_total ",
				"migration_metrics_skipped_total 0\n",
			} {
				if !strings.Contains(response.Body.String(), line) {
					t.Errorf("missing scrape sample %q", line)
				}
			}
		case <-time.After(time.Second):
			unlock()
			<-done
			t.Fatal("scrape blocked on startup lifecycle lock")
		}
	}
}

func TestStartupHTTPMetricsAndPprof(t *testing.T) {
	app := &App{}
	reg := prometheus.NewRegistry()
	reg.MustRegister(newMigrationCollector(app))
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
	server := httptest.NewServer(mux)
	defer server.Close()
	app.Lock()
	defer app.Unlock()
	client := &http.Client{Timeout: time.Second}
	for _, path := range []string{"/metrics", "/debug/pprof/goroutine?debug=1"} {
		response, err := client.Get(server.URL + path)
		if err != nil {
			t.Fatal(path, err)
		}
		_, err = io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != 200 {
			t.Fatal(path, response.StatusCode, err)
		}
	}
}

func TestStartupCaptureDirectGauge(t *testing.T) {
	app := &App{}
	s := &startupInput{sealed: make(chan struct{})}
	app.startupCaptureState.Store(s)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(newMigrationCollector(app))
	for _, direct := range []bool{false, true} {
		s.direct.Store(direct)
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, family := range families {
			if family.GetName() == "startup_capture_direct" {
				want := float64(0)
				if direct {
					want = 1
				}
				if family.Metric[0].GetGauge().GetValue() != want || !strings.Contains(family.GetHelp(), "ordinary cache admission and input logging") {
					t.Fatal("direct gauge/help", family)
				}
				found = true
			}
		}
		if !found {
			t.Fatal("missing direct gauge")
		}
	}
}
