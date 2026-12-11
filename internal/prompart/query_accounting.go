package prompart

import (
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// queryAccounting is local to one request. Selects count distinct label sets,
// source chunks in the requested window, and fetched samples before the merge.
type queryAccounting struct {
	limits  prom.QueryLimits
	series  map[string]struct{}
	key     []byte
	chunks  int64
	samples int64
}

func (a *queryAccounting) addSeries(key labels.Labels) error {
	if a.limits.MaxFetchedSeries == 0 {
		return nil
	}
	if a.series == nil {
		a.series = make(map[string]struct{})
	}
	a.key = key.Bytes(a.key)
	if _, ok := a.series[string(a.key)]; ok {
		return nil
	}
	if int64(len(a.series)) >= a.limits.MaxFetchedSeries {
		return &prom.QueryLimitError{Reason: prom.FetchedSeriesLimit, Limit: a.limits.MaxFetchedSeries}
	}
	a.series[string(a.key)] = struct{}{}
	return nil
}

func (a *queryAccounting) addChunks(n int64) error {
	return chargeQueryLimit(&a.chunks, n, a.limits.MaxFetchedChunks, prom.FetchedChunksLimit)
}

func (a *queryAccounting) addSamples(n int64) error {
	return chargeQueryLimit(&a.samples, n, a.limits.MaxSamples, prom.FetchedSamplesLimit)
}

func chargeQueryLimit(total *int64, n, limit int64, reason string) error {
	if limit == 0 {
		return nil
	}
	if n > limit-*total {
		return &prom.QueryLimitError{Reason: reason, Limit: limit}
	}
	*total += n
	return nil
}
