package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/prom"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/prometheus/prometheus/util/annotations"
)

// The public PromQL and remote-read frontend lives in CarbonAPI. Exercise the
// native Select handler in-process and supply just the HTTP adapters needed by
// the two rule groups. The receiver and Select handler share one durable owner.
func startReleaseBackend(t *testing.T) (writeURL, readOrigin string) {
	t.Helper()
	owner, err := v2daemon.OpenPrometheusStore(t.Context(), v2daemon.PrometheusConfig{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	selectListener := carbonserver.NewCarbonserverListener(nil)
	selectListener.SetPromParts(owner.Reader())
	t.Cleanup(func() {
		// The frontend has drained by now. Seal pending writes before the
		// Select listener shuts down the reader shared with the owner.
		if err := errors.Join(owner.Close(), selectListener.Stop()); err != nil {
			t.Error(err)
		}
	})
	if err := selectListener.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	receiver, err := promreceiver.New(promreceiver.Options{Listen: "127.0.0.1:0"}, owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(receiver.Stop)

	engine := promql.NewEngine(promql.EngineOpts{
		MaxSamples: 1000, Timeout: time.Second, Parser: parser.NewParser(parser.Options{}),
	})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/query", func(w http.ResponseWriter, req *http.Request) {
		ts, err := time.Parse(time.RFC3339Nano, req.FormValue("time"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		tenant := req.Header.Get(rulesapi.TenantHeader)
		queryable := storage.QueryableFunc(func(mint, maxt int64) (storage.Querier, error) {
			return &releaseQuerier{selectListener, tenant, mint, maxt}, nil
		})
		query, err := engine.NewInstantQuery(req.Context(), queryable, nil, req.FormValue("query"), ts)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer query.Close()
		result, err := query.Exec(req.Context()).Vector()
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		if result == nil {
			result = promql.Vector{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"data":   map[string]any{"resultType": "vector", "result": result},
		})
	})
	mux.HandleFunc("POST /api/v1/read", func(w http.ResponseWriter, req *http.Request) {
		read, err := remote.DecodeReadRequest(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		response := &prompb.ReadResponse{}
		for _, query := range read.Queries {
			matchers, err := remote.FromLabelMatchers(query.Matchers)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			q := releaseQuerier{selectListener, req.Header.Get(rulesapi.TenantHeader), query.StartTimestampMs, query.EndTimestampMs}
			result, err := q.read(req.Context(), matchers)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			response.Results = append(response.Results, result)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Header().Set("Content-Encoding", "snappy")
		_ = remote.EncodeReadResponse(response, w)
	})
	frontend := httptest.NewServer(mux)
	t.Cleanup(frontend.Close)
	return "http://" + receiver.Addr().String() + "/api/v1/push", frontend.URL
}

type releaseQuerier struct {
	listener   *carbonserver.CarbonserverListener
	tenant     string
	start, end int64
}

func (q *releaseQuerier) read(ctx context.Context, matchers []*labels.Matcher) (*prompb.QueryResult, error) {
	selectReq := prom.SelectRequest{Tenant: q.tenant, Start: q.start, End: q.end}
	for _, m := range matchers {
		selectReq.Matchers = append(selectReq.Matchers, prom.Matcher{Name: m.Name, Type: m.Type.String(), Value: m.Value})
	}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, prom.SelectPath, bytes.NewReader(prom.EncodeSelectRequest(selectReq)))
	req.Header.Set(rulesapi.TenantHeader, q.tenant)
	res := httptest.NewRecorder()
	response, _ := q.listener.SelectInProcess(res, req)
	if res.Code != http.StatusOK || response == nil {
		return nil, fmt.Errorf("native Select HTTP %d: %s", res.Code, res.Body)
	}
	result := &prompb.QueryResult{}
	for _, row := range response.Series {
		series := &prompb.TimeSeries{Labels: prompb.FromLabels(row.Labels, nil)}
		for _, sample := range row.Samples {
			if sample.Histogram != nil {
				return nil, fmt.Errorf("release fixture must use float samples")
			}
			series.Samples = append(series.Samples, prompb.Sample{Timestamp: sample.Timestamp, Value: sample.Value})
		}
		result.Timeseries = append(result.Timeseries, series)
	}
	return result, nil
}

func (q *releaseQuerier) Select(ctx context.Context, sorted bool, _ *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	result, err := q.read(ctx, matchers)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	return remote.FromQueryResult(sorted, result)
}

func (*releaseQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, fmt.Errorf("label discovery is outside the release smoke")
}

func (*releaseQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, fmt.Errorf("label discovery is outside the release smoke")
}

func (*releaseQuerier) Close() error { return nil }
