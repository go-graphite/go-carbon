package carbon

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestV2MetricsBothExporters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reader *v2read.Reader
		count  int
	}{
		{"shadow", nil, 16},
		{"serving", &v2read.Reader{}, 21},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := prometheus.NewPedanticRegistry()
			app := &App{Config: NewConfig(), PromRegisterer: reg}
			sample := func() v2core.Observation {
				return v2core.Observation{SealNanoseconds: 1_250_000_000, FlushNanoseconds: 500_000_000,
					Pending: v2core.L0Stats{Segments: 3, Rows: 150, Bytes: 4096}}
			}

			app.Config.Prometheus.Enabled = false
			if err := app.startV2Metrics(sample, tc.reader); err != nil {
				t.Fatal(err)
			}
			if got, err := reg.Gather(); err != nil || len(got) != 0 {
				t.Fatalf("scrape with Prometheus disabled got %d families, err=%v", len(got), err)
			}
			graphite := make(map[string]float64)
			app.v2Metrics.Stat(func(name string, value float64) { graphite["v2_"+name] = value })
			app.stopV2Metrics()

			app.Config.Prometheus.Enabled = true
			if err := app.startV2Metrics(sample, tc.reader); err != nil {
				t.Fatal(err)
			}
			problems, err := testutil.GatherAndLint(reg)
			if err != nil || len(problems) != 0 {
				t.Fatalf("promlinter: %v, %v", problems, err)
			}
			families, err := reg.Gather()
			if err != nil || len(families) != tc.count || len(families) != len(graphite) {
				t.Fatalf("scrape=%d families, Graphite=%d series, err=%v", len(families), len(graphite), err)
			}
			for _, family := range families {
				points := family.GetMetric()
				if len(points) != 1 || len(points[0].GetLabel()) != 0 {
					t.Fatalf("unexpected cardinality for %s", family.GetName())
				}
				point := points[0]
				value := point.GetGauge().GetValue()
				if strings.HasSuffix(family.GetName(), "_total") {
					if point.Counter == nil {
						t.Fatalf("%s was not exported as a counter", family.GetName())
					}
					value = point.GetCounter().GetValue()
				} else if point.Gauge == nil {
					t.Fatalf("%s was not exported as a gauge", family.GetName())
				}
				if want, ok := graphite[family.GetName()]; !ok || value != want {
					t.Fatalf("%s = %g in Prometheus and %g in Graphite", family.GetName(), value, want)
				}
			}
			if graphite["v2_seal_seconds_total"] != 1.25 || graphite["v2_flush_seconds_total"] != .5 ||
				graphite["v2_pending_bytes"] != 4096 || graphite["v2_pending_points"] != 150 {
				t.Fatalf("unexpected metric units: %v", graphite)
			}
			app.stopV2Metrics()
			if got, err := reg.Gather(); err != nil || len(got) != 0 {
				t.Fatalf("scrape after stop got %d families, err=%v", len(got), err)
			}
		})
	}
}

func TestLocalCollectorV2MetricsShadowAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const diagnostic, classic = "test.v2.seals_total", "test.cache.queries"
		core := cache.New()
		observed := make(chan string, 2)
		core.SetAdmissionObserver(func(name string, _ []points.Point) { observed <- name })
		app := &App{Config: NewConfig(), Cache: core, v2Mirror: &shadowMirror{}}
		app.Config.Common.GraphPrefix = "test"
		app.Config.Common.MetricEndpoint = MetricEndpointLocal
		app.Config.Common.MetricInterval = &Duration{time.Hour}

		collector := NewCollector(app)
		defer collector.Stop()
		collector.data <- points.OnePoint(diagnostic, 1, 1)
		collector.data <- points.OnePoint(classic, 2, 1)
		synctest.Wait()

		if len(observed) != 1 || <-observed != classic {
			t.Fatal("only the existing classic stat should enter the shadow tap")
		}
		for _, name := range []string{diagnostic, classic} {
			if len(core.Get(name)) != 1 {
				t.Fatalf("classic cache is missing %s", name)
			}
		}
	})
}
