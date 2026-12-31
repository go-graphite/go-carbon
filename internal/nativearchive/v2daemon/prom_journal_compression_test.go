package v2daemon

import (
	"bytes"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
)

func TestPrometheusJournalCompressionParity(t *testing.T) {
	type result struct {
		frames [][]byte
		rows   []prom.SelectSeries
	}
	run := func(t *testing.T, pipeline bool) result {
		t.Helper()
		_, cfg := journalStoreTest(t)
		cfg.JournalS3.GroupWindow = time.Millisecond
		cfg.JournalS3.GroupPipeline = pipeline
		p := openJournalTestStore(t, cfg)
		now := time.UnixMilli(1000)
		floats := string(prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "kind", Value: "scalar"}}))
		histograms := string(prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "kind", Value: "histogram"}}))
		write := func(batch ...prom.WriteSeries) promWrite {
			return promWrite{
				promRequest: promRequest{tenant: "one", batch: batch, arrival: now.UnixMilli(), now: now},
				result:      make(chan promWriteResult, 1),
			}
		}
		scalar := func(ts int64, value float64) promWrite {
			return write(prom.WriteSeries{Name: floats, Data: []points.Point{{Timestamp: ts, Value: value}}})
		}
		var got result
		commit := func(writes ...promWrite) {
			t.Helper()
			first := p.sequence + 1
			p.commit(writes)
			for _, w := range writes {
				if r := <-w.result; r.err != nil || r.rejected != nil {
					t.Fatalf("commit: %v, %v", r.err, r.rejected)
				}
			}
			if p.sequence >= first {
				got.frames = append(got.frames, speculativeTestFrame(t, p, first))
			}
		}

		commit()
		commit(write(), write())
		if p.sequence != 0 {
			t.Fatal("empty requests published a journal frame")
		}
		commit(scalar(1, math.Copysign(0, -1)))
		group := make([]promWrite, inputlog.MaxRequestGroup)
		for i := range group {
			group[i] = scalar(int64(i)+2, float64(i))
		}
		commit(group...)
		commit(write(prom.WriteSeries{Name: histograms, Samples: []prom.SelectSample{{
			Timestamp: 1,
			Histogram: &histogramwire.Histogram{Timestamp: 1, Float: &histogram.FloatHistogram{
				Count: 2, ZeroCount: 2,
			}},
		}}}))
		if len(got.frames) != 3 || p.sequence != inputlog.MaxRequestGroup+2 {
			t.Fatalf("got %d frames through sequence %d", len(got.frames), p.sequence)
		}

		selectRows := func(store *PrometheusStore) []prom.SelectSeries {
			t.Helper()
			rows, err := store.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 0, End: 1000,
				Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}})
			if err != nil {
				t.Fatal(err)
			}
			return rows
		}
		got.rows = selectRows(p)
		if len(got.rows) != 2 || len(got.rows[0].Samples) != 1 || got.rows[0].Samples[0].Histogram == nil ||
			len(got.rows[1].Samples) != inputlog.MaxRequestGroup+1 {
			t.Fatal("live readback did not contain both complete series")
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		cfg.Path = t.TempDir()
		cfg.JournalS3.RequireExisting = true
		if restored := selectRows(openJournalTestStore(t, cfg)); !reflect.DeepEqual(got.rows, restored) {
			t.Fatal("empty-cache restore differs")
		}
		return got
	}

	serial, overlapped := run(t, false), run(t, true)
	if !slices.EqualFunc(serial.frames, overlapped.frames, bytes.Equal) {
		t.Fatal("pipeline compression changed the journal frames")
	}
	if !reflect.DeepEqual(serial.rows, overlapped.rows) {
		t.Fatal("pipeline compression changed the live rows")
	}
}
