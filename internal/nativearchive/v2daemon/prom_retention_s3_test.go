package v2daemon

import (
	"bytes"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/prompb"
)

func TestPrometheusS3RetentionObserveParityAndColdRestore(t *testing.T) {
	const stale = 0x7ff0000000000002
	write := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: 1, Value: math.Float64frombits(stale)}, {Timestamp: 2, Value: 2}},
	}}}
	raw, err := write.Marshal()
	require(t, err)
	payload := snappy.Encode(nil, raw)

	type reply struct {
		code int
		body string
	}
	var off []reply
	for _, mode := range []prompart.S3RetentionMode{prompart.S3RetentionOff, prompart.S3RetentionObserve} {
		t.Run(string(mode), func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			cfg.RemoteRetention = mode
			registry := prometheus.NewPedanticRegistry()
			var err error
			cfg.Metrics, err = prommetrics.NewOwner(registry)
			require(t, err)
			if mode == prompart.S3RetentionObserve {
				require(t, cfg.Metrics.EnableRetention(registry))
			}
			p := openJournalTestStore(t, cfg)
			r, err := promreceiver.New(promreceiver.Options{Listen: "127.0.0.1:0"}, p)
			require(t, err)
			t.Cleanup(r.Stop)
			var replies []reply
			for i, body := range [][]byte{payload, []byte("bad snappy")} {
				req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(body))
				req.Header.Set("X-Scope-OrgID", "one")
				req.Header.Set("Content-Encoding", "snappy")
				req.Header.Set("Content-Type", "application/x-protobuf")
				out := httptest.NewRecorder()
				r.ServeHTTP(out, req)
				wantStatus := []int{http.StatusOK, http.StatusBadRequest}[i]
				if out.Code != wantStatus {
					t.Fatalf("write %d: status %d, body %q, want %d", i, out.Code, out.Body.String(), wantStatus)
				}
				replies = append(replies, reply{out.Code, out.Body.String()})
			}
			if mode == prompart.S3RetentionOff {
				off = replies
			} else if !slices.Equal(replies, off) {
				t.Fatalf("observe changed write replies: %v vs %v", replies, off)
			}
			r.Stop()
			require(t, p.Close())

			// Open with an empty disk and let the actual store start its worker.
			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			journalTestSamples(t, p, stale, math.Float64bits(2))
			plan, err := p.journalLease.PlanRetention()
			require(t, err)
			if plan.Journal != 1 || plan.Checkpoint != 1 || plan.Base != 0 || plan.Catalog != 0 || len(plan.Candidates) != 0 {
				t.Fatalf("legacy checkpoint unexpectedly permitted reclamation: %+v", plan)
			}
			if mode == prompart.S3RetentionObserve {
				deadline := time.NewTimer(time.Second)
				defer deadline.Stop()
				check := time.NewTicker(time.Millisecond)
				defer check.Stop()
				for !observedRetentionCheckpoint(t, registry, 1) {
					select {
					case <-check.C:
					case <-deadline.C:
						t.Fatal("observe worker did not report the committed checkpoint")
					}
				}
			}
			p.blockPublication.stop()
			before := objects.snapshot()
			if mode == prompart.S3RetentionObserve {
				p.observeRemoteRetention(t.Context())
			}
			after := objects.snapshot()
			if !maps.EqualFunc(before, after, func(a, b journalObject) bool {
				return a.etag == b.etag && a.checksum == b.checksum && bytes.Equal(a.data, b.data)
			}) {
				t.Fatal("observe scan changed the stored objects")
			}
			objects.mu.Lock()
			deletes := objects.deleteCalls
			objects.mu.Unlock()
			if deletes != 0 {
				t.Fatalf("retention mode %q issued %d DeleteObjects calls", mode, deletes)
			}
			if mode == prompart.S3RetentionOff && observedRetentionCheckpoint(t, registry, 1) {
				t.Fatal("off mode exported an observed checkpoint")
			}
			require(t, p.Close())
		})
	}
}

func observedRetentionCheckpoint(t *testing.T, registry *prometheus.Registry, want float64) bool {
	t.Helper()
	families, err := registry.Gather()
	require(t, err)
	for _, f := range families {
		if !strings.HasSuffix(f.GetName(), "retention_frontier") {
			continue
		}
		for _, metric := range f.Metric {
			if len(metric.Label) == 1 && metric.Label[0].GetValue() == "checkpoint" && metric.GetGauge().GetValue() == want {
				return true
			}
		}
	}
	return false
}
