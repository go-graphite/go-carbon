package v2daemon

import (
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
)

// History owns times strictly below the cutover. Reject those samples
// before journaling, so installing the combined reader can never mask an ACK.
func freezePrometheusHistory(tenant string, series prom.WriteSeries, cutover int64) (prom.WriteSeries, error) {
	var rejected error
	tooOld := func(ts int64) bool {
		if ts >= cutover {
			return false
		}
		if rejected == nil {
			rejected = promWriteError(tenant, series.Name, ts,
				"the sample has been rejected because its timestamp precedes the writable cutover", "sample-timestamp-too-old")
		}
		return true
	}
	series.Data = slices.DeleteFunc(series.Data, func(p points.Point) bool { return tooOld(p.Timestamp) })
	series.Samples = slices.DeleteFunc(series.Samples, func(s prom.SelectSample) bool { return tooOld(s.Timestamp) })
	if series.Created < cutover {
		series.Created = 0
	}
	return series, rejected
}

func (p *PrometheusStore) keepPrometheusLateSample(tenant, name string, sample prom.SelectSample) (bool, error) {
	existing, found, err := p.prometheusSampleAt(tenant, name, sample.Timestamp)
	return err == nil && (!found || p.archive.policy != nil && prompart.PreferIntakeSample(sample, existing)), err
}

func (p *PrometheusStore) preparePrometheusHead(batches map[string][]prom.WriteSeries) (prompart.FloatHead, int, error) {
	if p.archive.format {
		return prompart.PrepareArchiveFloatHead(batches)
	}
	return prompart.PrepareFloatHead(batches)
}
