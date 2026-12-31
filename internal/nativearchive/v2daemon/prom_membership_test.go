package v2daemon

import (
	"math"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
)

func TestPrometheusOwnerMembership(t *testing.T) {
	const tenant = "one"
	const base = int64(1797235200000)
	const block = int64(7200000)
	ctx := t.Context()
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour, OutOfOrderWindow: 6 * time.Hour}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := p.Close(); err != nil {
				t.Error(err)
			}
		})
		return p
	}
	p := open()
	write := func(metric string, stamps []int64, typed, stale bool) {
		t.Helper()
		row := prom.WriteSeries{
			Name: string(prom.AppendValidatedName(nil, tenant, metric, []prom.Label{{Name: "member", Value: metric}})),
		}
		for i, t := range stamps {
			n := i + 1
			if typed {
				h := &histogram.Histogram{Count: uint64(n), ZeroCount: uint64(n), Sum: float64(n)}
				if stale && i == 1 {
					h = &histogram.Histogram{Sum: math.Float64frombits(value.StaleNaN)}
				}
				point := prom.SelectSample{Timestamp: base + t, Histogram: &histogramwire.Histogram{
					Timestamp: base + t, Int: h,
				}}
				row.Samples = append(row.Samples, point)
			} else {
				v := float64(n)
				if stale && i == 1 {
					v = math.Float64frombits(value.StaleNaN)
				}
				row.Data = append(row.Data, points.Point{Timestamp: base + t, Value: v})
			}
		}
		reject, err := p.AppendPrometheus(ctx, tenant, []prom.WriteSeries{row})
		if reject != nil || err != nil {
			t.Fatalf("append %s: reject=%v err=%v", metric, reject, err)
		}
	}

	regular := make([]int64, 150)
	for i := range regular {
		regular[i] = 1000 * int64(i)
	}
	write("regular", regular, false, false)
	write("irregular", []int64{0, 1000, 10000, 80000, 120000, 1800000}, false, false)
	write("split", []int64{block - 80000, block - 50000, block + 10000, block + 60000}, false, false)
	write("stale", []int64{0, 10000, 90000}, false, true)
	write("histogram", []int64{0, 10000, 90000}, true, false)
	write("histstale", []int64{0, 10000, 90000}, true, true)
	write("late", []int64{0, 90000, 200000}, false, false)
	write("ooo_only_gap", []int64{200000}, false, false)
	write("late", []int64{60000, 30000}, false, false)
	write("ooo_only_gap", []int64{30000, 90000}, false, false)

	check := func(stage string) {
		t.Helper()
		for _, test := range []struct {
			name, metric string
			start, end   int64
			rows, points int
		}{
			{"before-first", "regular", -1, -1, 0, 0},
			{"first", "regular", 0, 0, 1, 1},
			{"regular-gap", "regular", 500, 500, 1, 0},
			{"predicted-end-minus-1", "regular", 117999, 117999, 1, 0},
			{"predicted-end-plus-1", "regular", 118500, 118500, 1, 0},
			{"120-gap", "regular", 119500, 119500, 1, 0},
			{"last", "regular", 149000, 149000, 1, 1},
			{"after-last", "regular", 149001, 149001, 0, 0},
			{"irregular-gap", "irregular", 100001, 101999, 1, 0},
			{"long-gap", "irregular", 1000000, 1000400, 1, 0},
			{"split-left", "split", block - 60000, block - 59999, 1, 0},
			{"split-middle", "split", block - 10000, block + 1000, 0, 0},
			{"split-right", "split", block + 20000, block + 30000, 1, 0},
			{"stale-point", "stale", 10000, 10000, 1, 1},
			{"stale-gap", "stale", 20000, 30000, 1, 0},
			{"histogram-point", "histogram", 10000, 10000, 1, 1},
			{"histogram-gap", "histogram", 20000, 30000, 1, 0},
			{"histogram-stale", "histstale", 10000, 10000, 1, 1},
			{"histogram-stale-gap", "histstale", 20000, 30000, 0, 0},
			{"late-point", "late", 30000, 30000, 1, 1},
			{"late-gap", "late", 40000, 50000, 1, 0},
			{"ooo-head-gap", "ooo_only_gap", 40000, 50000, 1, 0},
			{"outside-ooo", "ooo_only_gap", 150000, 150000, 1, 0},
			{"no-series", "missing", 0, 150000, 0, 0},
			{"last-in-head", "split", block + 60000, block + 60000, 1, 1},
			{"after-head-end", "split", block + 60001, block + 60001, 0, 0},
		} {
			r := p.Reader()
			req := prom.SelectRequest{Tenant: tenant, Start: base + test.start, End: base + test.end,
				Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: test.metric}}}
			req.LabelsOnly = true
			rows, err := r.Select(ctx, req)
			if err != nil || len(rows) != test.rows {
				t.Errorf("%s %s discovery: got %d rows, want %d, err=%v", stage, test.name, len(rows), test.rows, err)
			}
			req.LabelsOnly, req.KeepSourceSeries = false, true
			rows, err = r.Select(ctx, req)
			var samples int
			for _, row := range rows {
				samples += len(row.Samples)
			}
			if err != nil || len(rows) != test.rows || samples != test.points {
				t.Errorf("%s %s read: got %d rows and %d samples, want %d/%d, err=%v",
					stage, test.name, len(rows), samples, test.rows, test.points, err)
			}
			var wantValues, wantNames []string
			if test.name != "no-series" && test.start >= 0 && test.end <= block+60000 {
				wantValues, wantNames = []string{test.metric}, []string{"__name__", "member"}
			}
			names, err := r.DiscoverLabels(ctx, req, prom.QueryLimits{})
			if err != nil || !slices.Equal(names, wantNames) {
				t.Errorf("%s %s label names: got %v, want %v, err=%v", stage, test.name, names, wantNames, err)
			}
			req.Label = "member"
			values, err := r.DiscoverLabels(ctx, req, prom.QueryLimits{})
			if err != nil || !slices.Equal(values, wantValues) {
				t.Errorf("%s %s label values: got %v, want %v, err=%v", stage, test.name, values, wantValues, err)
			}
		}
	}
	check("live")
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	check("sealed restart")
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(p.parts); err != nil {
		t.Fatal(err)
	}
	p = open()
	check("journal restart")
}
