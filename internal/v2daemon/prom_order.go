package v2daemon

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/common/model"
)

// The donor uses the half-head-block boundary for ordinary appends and the
// tenant high water for the configured out-of-order window.
const promHeadHalfBlockMS = int64(time.Hour / time.Millisecond)

func promSubtract(timestamp, millis int64) int64 {
	if timestamp < math.MinInt64+millis {
		return math.MinInt64
	}
	return timestamp - millis
}

func (p *PrometheusStore) admitPrometheus(req promRequest, accepted map[string][]points.Point) (promRequest, error, error) {
	out := req
	out.batch = make([]prom.WriteSeries, 0, len(req.batch))
	var rejected error
	maximum, hasMax := p.tenantMax[req.tenant]
	minimum, cutoff := int64(math.MinInt64), int64(math.MinInt64)
	if hasMax {
		minimum = promSubtract(maximum, promHeadHalfBlockMS)
		cutoff = promSubtract(maximum, p.window.Milliseconds())
	}
	for _, series := range req.batch {
		if cutover, ok := p.cutover[req.tenant]; ok {
			var reject error
			series, reject = freezePrometheusHistory(req.tenant, series, cutover)
			if rejected == nil {
				rejected = reject
			}
		}
		key := p.latest.encode(series.Name)
		previousLatest, previouslyFound := p.latest.points[string(key)]
		latest, found := previousLatest, previouslyFound
		if len(series.Samples) != 0 {
			admitted, last, reject, err := p.admitTyped(req.tenant, series, key, latest, found, minimum, cutoff, accepted)
			if rejected == nil {
				rejected = reject
			}
			if err != nil {
				return out, rejected, err
			}
			if len(admitted.Samples) == 0 {
				continue
			}
			out.batch = append(out.batch, admitted)
			if !hasMax || last > maximum {
				maximum, hasMax = last, true
			}
			continue
		}
		series.Data = appendCreatedFloat(series.Data, series.Created, minimum, latestTime(latest, found))
		latestHistogram := p.latest.histograms[string(key)] != nil
		data := series.Data[:0]
		for _, point := range series.Data {
			switch {
			case found && point.Timestamp == latest.Timestamp && point.Timestamp >= minimum:
				if latestHistogram && rejected == nil {
					rejected = promWriteError(req.tenant, series.Name, point.Timestamp,
						"duplicate sample for timestamp: overrides not allowed", "sample-duplicate-timestamp")
				} else if math.Float64bits(point.Value) != math.Float64bits(latest.Value) && rejected == nil {
					rejected = promWriteError(req.tenant, series.Name, point.Timestamp,
						fmt.Sprintf("duplicate sample for timestamp %d; overrides not allowed: existing %g, new value %g",
							point.Timestamp, latest.Value, point.Value), "sample-duplicate-timestamp")
				}
				continue
			case (point.Timestamp < minimum || found && point.Timestamp < latest.Timestamp) &&
				(p.window == 0 || point.Timestamp < cutoff):
				if rejected == nil {
					rejected = promOutOfOrderError(req.tenant, series.Name, point.Timestamp, minimum, p.window)
				}
				continue
			case point.Timestamp >= minimum && (!found || point.Timestamp > latest.Timestamp):
				latest, found, latestHistogram = point, true, false
			default:
				if p.window == 0 || point.Timestamp < cutoff || found && point.Timestamp == latest.Timestamp {
					continue
				}
				if p.archive.policy == nil && (promHasTimestamp(data, point.Timestamp) || promHasTimestamp(accepted[series.Name], point.Timestamp)) {
					continue
				}
				keep, err := p.keepPrometheusLateSample(req.tenant, series.Name, prom.SelectSample{Timestamp: point.Timestamp, Value: point.Value})
				if err != nil {
					return out, rejected, err
				}
				if !keep {
					continue
				}
				if !found || point.Timestamp > latest.Timestamp {
					latest, found, latestHistogram = point, true, false
				}
			}
			data = append(data, point)
		}
		if len(data) == 0 {
			continue
		}
		if !slices.IsSortedFunc(data, promCompareTime) {
			slices.SortFunc(data, promCompareTime)
		}
		out.batch = append(out.batch, prom.WriteSeries{Name: series.Name, Data: data})
		if previous := accepted[series.Name]; previous != nil {
			data = append(previous[:len(previous):len(previous)], data...)
		}
		accepted[series.Name] = data
		if !previouslyFound || latest.Timestamp > previousLatest.Timestamp {
			p.latest.advanceTyped(key, latest, nil)
		}
		if !hasMax || latest.Timestamp > maximum {
			maximum, hasMax = latest.Timestamp, true
		}
	}
	if hasMax {
		p.noteTenantMax(req.tenant, maximum, true)
	}
	return out, rejected, nil
}

func promCompareTime(a, b points.Point) int {
	if a.Timestamp < b.Timestamp {
		return -1
	}
	if a.Timestamp > b.Timestamp {
		return 1
	}
	return 0
}

func promHasTimestamp(data []points.Point, ts int64) bool {
	for _, point := range data {
		if point.Timestamp == ts {
			return true
		}
	}
	return false
}

func (p *PrometheusStore) prometheusSampleAt(tenant, name string, ts int64) (prom.SelectSample, bool, error) {
	_, ls, err := prom.Parse(name)
	if err != nil {
		return prom.SelectSample{}, false, err
	}
	req := publicprom.SelectRequest{Tenant: tenant, Start: ts, End: ts}
	for _, l := range ls {
		req.Matchers = append(req.Matchers, publicprom.Matcher{Name: l.Name, Value: l.Value, Type: "="})
	}
	rows, err := p.reader.Select(context.Background(), req)
	if err != nil {
		return prom.SelectSample{}, false, err
	}
	for _, row := range rows {
		if row.Labels.Len() == len(ls) && len(row.Samples) != 0 {
			return row.Samples[0], true, nil
		}
	}
	return prom.SelectSample{}, false, nil
}

func promWriteError(tenant, name string, ts int64, detail, id string) error {
	_, ls, _ := prom.Parse(name)
	return fmt.Errorf("user=%s: %s (err-mimir-%s). The affected sample has timestamp %s and is from series %s",
		tenant, detail, id, time.UnixMilli(ts).UTC().Format(time.RFC3339Nano), prom.WriteLabelString(ls))
}

func promOutOfOrderError(tenant, name string, ts, minimum int64, window time.Duration) error {
	if window > 0 {
		return promWriteError(tenant, name, ts, "the sample has been rejected because another sample with a more recent timestamp has already been ingested and this sample is beyond the out-of-order time window of "+model.Duration(window).String(), "sample-timestamp-too-old")
	}
	if ts < minimum {
		return promWriteError(tenant, name, ts, "the sample has been rejected because its timestamp is too old", "sample-timestamp-too-old")
	}
	return promWriteError(tenant, name, ts, "the sample has been rejected because another sample with a more recent timestamp has already been ingested and out-of-order samples are not allowed", "sample-out-of-order")
}
