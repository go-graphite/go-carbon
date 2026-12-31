package carbonserver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/go-graphite/go-whisper"
)

type nativeArchiveReader struct {
	reader        *v2read.Reader
	unionClassic  bool
	now           func() time.Time
	findCache     expireCache
	findCacheInit sync.Once
}

// NewNativeReadHandler serves Find, Render and Info from an offline
// archive. The caller owns the reader and the HTTP server lifecycle.
func NewNativeReadHandler(reader *v2read.Reader, now func() time.Time, trieFind bool) http.Handler {
	if now == nil {
		now = time.Now
	}
	listener := NewCarbonserverListener(nil)
	listener.nativeArchive = &nativeArchiveReader{reader: reader, now: now}
	listener.SetTrieIndex(trieFind)
	listener.SetMaxGlobs(100)
	listener.SetMaxMetricsGlobbed(10_000_000)
	mux := http.NewServeMux()
	mux.HandleFunc("/render/", listener.renderHandler)
	mux.HandleFunc("/info/", listener.infoHandler)
	mux.HandleFunc("/metrics/find/", listener.findHandler)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		req.Body = http.MaxBytesReader(w, req.Body, 1<<20)
		mux.ServeHTTP(w, req)
	})
}

func (n *nativeArchiveReader) fetchTargets(ctx context.Context, targets map[timeRange][]target, emit func(response)) error {
	now := n.now().Unix()
	points := 0
	for tr, names := range targets {
		for _, t := range names {
			if !literalRenderTargets([]string{t.Name}) {
				return fmt.Errorf("%w: native Render requires literal names", v2read.ErrRange)
			}
			series, err := n.reader.Fetch(ctx, t.Name, int64(tr.from), int64(tr.until), now)
			if errors.Is(err, v2read.ErrNotFound) || errors.Is(err, v2read.ErrRange) {
				continue
			}
			if err != nil {
				return err
			}
			if series == nil {
				continue
			}
			points += len(series.Values)
			if points > v2read.MaxRenderPoints {
				return v2read.ErrTooLarge
			}
			emit(nativeRenderSeries(t.Name, t.PathExpression, tr, series))
		}
	}
	return nil
}

func nativeRenderSeries(name, expression string, tr timeRange, series *v2read.Series) response {
	return response{
		Name: name, PathExpression: expression,
		StartTime: series.From, StopTime: series.Until, StepTime: series.Step,
		Values: series.Values, RequestStartTime: int64(tr.from), RequestStopTime: int64(tr.until),
		ConsolidationFunc: titleizeAggrMethod(whisper.AggregationMethod(series.Policy.Method).String()),
		XFilesFactor:      series.Policy.XFilesFactor,
	}
}

func (n *nativeArchiveReader) info(ctx context.Context, name string) (metricInfo, error) {
	metric, err := n.reader.Info(ctx, name)
	if errors.Is(err, v2read.ErrNotFound) {
		return metricInfo{}, os.ErrNotExist
	}
	if err != nil {
		return metricInfo{}, err
	}
	p := metric.Policy
	out := metricInfo{
		aggregationMethod: titleizeAggrMethod(whisper.AggregationMethod(p.Method).String()),
		xFilesFactor:      p.XFilesFactor,
		retentions:        make([]retentionInfo, 0, len(p.Archives)),
	}
	for _, a := range p.Archives {
		out.maxRetention = max(out.maxRetention, a.Step*a.Count)
		out.retentions = append(out.retentions, retentionInfo{int(a.Step), int(a.Count)})
	}
	return out, nil
}

func nativeReadStatus(err error) int {
	switch {
	case errors.Is(err, os.ErrClosed), errors.Is(err, context.Canceled):
		return http.StatusServiceUnavailable
	case errors.Is(err, v2read.ErrRange), errors.Is(err, v2read.ErrTooLarge):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}
