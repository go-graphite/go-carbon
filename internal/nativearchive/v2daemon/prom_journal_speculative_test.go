package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
)

func speculativeTestBatch(tenant string, ts int64) []prom.WriteSeries {
	rows := make([]prom.WriteSeries, promJournalSpeculativeMinSeries)
	for i := range rows {
		labels := []prom.Label{{Name: "id", Value: fmt.Sprint(i)}}
		rows[i] = prom.WriteSeries{
			Name: string(prom.AppendValidatedName(nil, tenant, "metric", labels)),
			Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(1<<63 + uint64(i))}},
		}
	}
	return rows
}

func speculativeTestFrame(t *testing.T, p *PrometheusStore, first uint64) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(p.journal, promSequence("request", first)))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestPrometheusSpeculativeJournal(t *testing.T) {
	synctest.Test(t, testPrometheusSpeculativeJournal)
}

func testPrometheusSpeculativeJournal(t *testing.T) {
	now := time.Now()
	cfg := PrometheusConfig{
		SealInterval: time.Hour, OutOfOrderWindow: time.Minute,
		RulerGenerations: true, rulerNow: func() time.Time { return now },
		MaxExemplars: 2,
	}
	type snapshot struct {
		frames [][]byte
		rows   []prom.SelectSeries
		aux    publicprom.AuxiliaryBatch
	}
	run := func(t *testing.T, speculative bool) snapshot {
		cfg.Path = t.TempDir()
		limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxMetadataPerUser: 1}, "")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Limits = limits
		p := openJournalTestStore(t, cfg)
		if !speculative {
			p.journalEncoders = nil
		}
		makeReq := func(ts int64) promRequest {
			return promRequest{tenant: "one", batch: speculativeTestBatch("one", ts), now: now, arrival: now.UnixMilli()}
		}
		// The initial request changes the durable head census. Subsequent
		// in-order requests can use their submitted bytes as-is.
		if reject, err := p.enqueue(t.Context(), makeReq(100)); reject != nil || err != nil {
			t.Fatalf("seed: %v, %v", reject, err)
		}
		commit := func(reqs ...promRequest) {
			t.Helper()
			// Park the owner after its post-ACK work before driving a
			// deterministic request group from this goroutine.
			synctest.Wait()
			writes := make([]promWrite, len(reqs))
			for i, req := range reqs {
				writes[i] = promWrite{promRequest: req, result: make(chan promWriteResult, 1)}
				size := req.speculativeJournalSize()
				if speculative && size != 0 {
					zstd, err := newPromJournalZstd()
					if err != nil {
						t.Fatal(err)
					}
					enc := promJournalEncoder{zstd: zstd}
					work := enc.speculate(req, size)
					if work == nil {
						t.Fatal("expected speculative payload")
					}
					writes[i].speculative = work
				}
			}
			p.commit(writes)
			for _, w := range writes {
				if w.speculative != nil {
					<-w.speculative.done
				}
				if got := <-w.result; got.err != nil || got.rejected != nil {
					t.Fatalf("commit: %v, %v", got.rejected, got.err)
				}
			}
		}

		partial := makeReq(120)
		partial.batch[0].Data = append(slices.Clone(makeReq(110).batch[0].Data), partial.batch[0].Data...)
		commit(makeReq(110), partial) // The earlier entry makes the first point of partial a duplicate.
		commit(makeReq(120))          // Duplicate-only requests have no frame.
		late := makeReq(130)
		late.batch[0].Data = append(late.batch[0].Data, points.Point{Timestamp: 115, Value: 7})
		commit(late) // Adds late metadata and sorts the surviving points.

		typed := makeReq(140)
		typed.batch[0].Data = nil
		typed.batch[0].Created = 135
		typed.batch[0].Samples = []prom.SelectSample{{
			Timestamp: 140,
			Histogram: &histogramwire.Histogram{Timestamp: 140, Int: &histogram.Histogram{}},
		}}
		reject, err := p.enqueue(t.Context(), typed)
		if reject != nil || err != nil {
			t.Fatalf("typed: %v, %v", reject, err)
		}

		aux := publicprom.AuxiliaryBatch{
			Metadata: []publicprom.MetricMetadata{{MetricFamilyName: "metric"}, {MetricFamilyName: "discarded"}},
			Series: []publicprom.ExemplarSeries{{
				Labels:    []publicprom.Label{{Name: "__name__", Value: "missing"}},
				Exemplars: []publicprom.Exemplar{{Timestamp: 140}},
			}, {
				Labels:    []publicprom.Label{{Name: "__name__", Value: "metric"}, {Name: "id", Value: "0"}},
				Exemplars: []publicprom.Exemplar{{Timestamp: 140}},
			}},
		}
		wantExemplar := aux.Series[1]
		reject, err = p.AppendPrometheusTyped(t.Context(), "one", nil, aux, now)
		if err != nil || reject == nil || !strings.Contains(reject.Error(), "exemplar-series-missing") {
			t.Fatalf("auxiliary: %v, %v", reject, err)
		}
		stamp := rulerTestStamp(1, 1, 100, now.Add(time.Second))
		rule := points.Point{Timestamp: 150, Value: 12}
		ruleBatch := []prom.WriteSeries{{Name: string(prom.AppendValidatedName(nil, "one", "metric", nil)), Data: []points.Point{rule}}}
		reject, err = p.AppendPrometheusRuler(t.Context(), "one", ruleBatch, now, stamp, sha256.Sum256([]byte("rule")), nil)
		if reject != nil || err != nil {
			t.Fatalf("ruler write: %v, %v", reject, err)
		}

		var state snapshot
		auxRead := publicprom.AuxiliaryRequest{Tenant: "one", End: 150, Limit: -1,
			Matchers: [][]publicprom.Matcher{{{Name: "__name__", Value: "metric", Type: "="}}}}
		metadata, err := p.ReadPromAuxiliary(t.Context(), auxRead, true)
		if err != nil || !slices.Equal(metadata.Metadata, []publicprom.MetricMetadata{{MetricFamilyName: "metric"}}) {
			t.Fatalf("admitted metadata: %+v, %v", metadata, err)
		}
		for _, first := range []uint64{1, 2, 4, 5, 6, 7} {
			state.frames = append(state.frames, speculativeTestFrame(t, p, first))
		}
		if p.sequence != 7 {
			t.Fatalf("sequence %d, want 7", p.sequence)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{p.parts, p.checkpoints} {
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
		}
		reopened := openJournalTestStore(t, cfg)
		state.rows, err = reopened.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", End: 150})
		if err != nil || len(state.rows) != promJournalSpeculativeMinSeries+1 {
			t.Fatalf("reopened %d series: %v", len(state.rows), err)
		}
		state.aux, err = reopened.ReadPromAuxiliary(t.Context(), auxRead, false)
		if err != nil || !reflect.DeepEqual(state.aux.Series, []publicprom.ExemplarSeries{wantExemplar}) {
			t.Fatalf("replayed exemplars: %+v, %v", state.aux, err)
		}
		metadata, err = reopened.ReadPromAuxiliary(t.Context(), auxRead, true)
		if err != nil || !metadata.Empty() {
			t.Fatalf("quota-managed metadata must be repopulated after restart: %+v, %v", metadata, err)
		}
		if err := appendRulerTest(t, reopened, stamp, "rule", rule); err != nil || reopened.sequence != 7 {
			t.Fatalf("ruler retry after replay: sequence %d, err=%v", reopened.sequence, err)
		}
		return state
	}
	base, candidate := run(t, false), run(t, true)
	for i, frame := range base.frames {
		if !bytes.Equal(frame, candidate.frames[i]) {
			t.Fatalf("journal frame %d differs", i)
		}
	}
	if !reflect.DeepEqual(base.rows, candidate.rows) || !reflect.DeepEqual(base.aux, candidate.aux) {
		t.Fatal("journal replay differs")
	}
}

func TestPrometheusSpeculativeJournalRejectedAndRetried(t *testing.T) {
	now := time.Unix(100, 0)
	receipts := make([][]byte, 2)
	for i := range receipts {
		objects, cfg := journalStoreTest(t)
		limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{}, "")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Limits = limits
		p := openJournalTestStore(t, cfg)
		if i == 0 {
			p.journalEncoders = nil
		}
		write := func(ts int64) (error, error) {
			return p.AppendPrometheusTyped(t.Context(), "one", speculativeTestBatch("one", ts), publicprom.AuxiliaryBatch{}, now)
		}
		reject, err := write(1)
		if reject != nil || err != nil {
			t.Fatalf("seed: %v, %v", reject, err)
		}
		objects.setPut(func(w http.ResponseWriter, _ *http.Request, _ func()) {
			journalObjectError(w, 403, "AccessDenied")
		})
		reject, err = write(2)
		if reject != nil || !errors.Is(err, errPromJournalRetry) || p.sequence != 1 {
			t.Fatalf("retry: %v, %v (seq %d)", reject, err, p.sequence)
		}
		if _, err := os.Stat(filepath.Join(p.journal, promSequence("request", 2))); !os.IsNotExist(err) {
			t.Fatalf("local commit was published before receipt: %v", err)
		}
		objects.setPut(nil)
		reject, err = write(2)
		if reject != nil || err != nil || p.sequence != 2 {
			t.Fatalf("reconciled retry: %v, %v (seq %d)", reject, err, p.sequence)
		}
		receipts[i] = speculativeTestFrame(t, p, 2)

		rate, burst := 1.0, 1
		if err := p.ConfigureWriteLimits(prom.WriteLimits{IngestionRate: &rate, IngestionBurstSize: &burst}, ""); err != nil {
			t.Fatal(err)
		}
		reject, err = write(3)
		if reject == nil || err != nil || p.sequence != 2 {
			t.Fatalf("tenant limit: %v, %v (seq %d)", reject, err, p.sequence)
		}
	}
	if !bytes.Equal(receipts[0], receipts[1]) {
		t.Fatal("retried journal frames differ")
	}
}
