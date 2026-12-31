package v2daemon

import (
	"bytes"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestPrometheusJournalPreparedHeadParity(t *testing.T) {
	type outcome struct {
		rejections []string
		frames     [][]byte
		rows       []prom.SelectSeries
	}
	run := func(t *testing.T, pipeline bool) outcome {
		t.Helper()
		objects, cfg := checkpointStoreTest(t)
		cfg.JournalS3.GroupWindow = 25 * time.Millisecond
		cfg.JournalS3.GroupPipeline = pipeline
		cfg.OutOfOrderWindow = time.Hour
		rate, burst := 100.0, 7
		var err error
		cfg.Limits, err = prom.NewWriteLimitPolicy(prom.WriteLimits{
			MaxSeriesPerUser: 3, IngestionRate: &rate, IngestionBurstSize: &burst,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		p := openJournalTestStore(t, cfg)

		var got outcome
		var framesMu sync.Mutex
		var frames [][]byte
		setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, frame []byte, persist func()) {
			if strings.Contains(r.URL.Path, "/request-") {
				framesMu.Lock()
				frames = append(frames, frame)
				firstAttempt := len(frames) == 1
				framesMu.Unlock()
				if firstAttempt {
					journalObjectError(w, http.StatusForbidden, "AccessDenied")
					return
				}
			}
			persist()
		})
		series := func(id string, data ...points.Point) prom.WriteSeries {
			name := prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "id", Value: id}})
			return prom.WriteSeries{Name: string(name), Data: data}
		}
		point := func(t int64, v float64) points.Point { return points.Point{Timestamp: t, Value: v} }
		clock := time.UnixMilli(120)
		write := func(batch ...prom.WriteSeries) promWrite {
			return promWrite{
				promRequest: promRequest{tenant: "one", batch: batch, arrival: clock.UnixMilli(), now: clock},
				result:      make(chan promWriteResult, 1),
			}
		}
		selectRows := func(p *PrometheusStore) []prom.SelectSeries {
			t.Helper()
			rows, err := p.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 0, End: 120,
				Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}})
			if err != nil {
				t.Fatal(err)
			}
			return rows
		}

		// Commit identical groups in both modes. Keep grouping deterministic
		// and exercise real admission, journal IO and the active reader.
		first := []promWrite{
			write(series("a", point(100, 1)), series("b", point(100, 2))),
			write(series("a", point(100, 1), point(100, 9), point(98, 3)), series("c", point(101, 4))),
			write(series("d", point(102, 5))),
			write(series("a", point(103, 6))),
		}
		p.commit(first)
		for _, w := range first {
			res := <-w.result
			if !errors.Is(res.err, errPromJournalRetry) {
				t.Fatalf("first PUT result: %+v", res)
			}
			if res.rejected == nil {
				got.rejections = append(got.rejections, "")
			} else {
				got.rejections = append(got.rejections, res.rejected.Error())
			}
		}
		for i, want := range []string{"", "duplicate sample", "per-user series limit", "ingestion rate limit"} {
			if want == "" && got.rejections[i] != "" || want != "" && !strings.Contains(got.rejections[i], want) {
				t.Errorf("rejection %d = %q, want %q", i, got.rejections[i], want)
			}
		}
		if visible := selectRows(p); len(visible) != 0 {
			t.Fatalf("failed PUT left a visible head: %+v", visible)
		}

		clock = clock.Add(time.Second)
		second := []promWrite{write(series("a", point(110, 7))), write(series("c", point(111, 8)))}
		p.commit(second)
		for _, w := range second {
			if err := pipelineTestResult(t, w.result); err != nil {
				t.Fatal(err)
			}
		}
		framesMu.Lock()
		got.frames = slices.Clone(frames)
		framesMu.Unlock()
		if len(got.frames) != 3 || !bytes.Equal(got.frames[0], got.frames[1]) {
			t.Fatalf("expected the failed frame, its byte-identical retry and the next frame, got %d frames", len(got.frames))
		}
		got.rows = selectRows(p)
		if len(got.rows) != 3 || len(got.rows[0].Samples) != 3 || got.rows[0].Samples[0].Timestamp != 98 {
			t.Fatalf("late or duplicate admission changed: %+v", got.rows)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		cfg.Path = t.TempDir()
		cfg.JournalS3.RequireExisting = true
		if restored := selectRows(openJournalTestStore(t, cfg)); !reflect.DeepEqual(got.rows, restored) {
			t.Fatalf("empty-cache restore differs: %+v versus %+v", got.rows, restored)
		}
		return got
	}

	serial, overlapped := run(t, false), run(t, true)
	if !slices.Equal(serial.rejections, overlapped.rejections) {
		t.Errorf("admission differs: %q versus %q", serial.rejections, overlapped.rejections)
	}
	if !slices.EqualFunc(serial.frames, overlapped.frames, bytes.Equal) {
		t.Error("overlapping head preparation changed the journal frames")
	}
	if !reflect.DeepEqual(serial.rows, overlapped.rows) {
		t.Errorf("live rows differ: %+v versus %+v", serial.rows, overlapped.rows)
	}
}
