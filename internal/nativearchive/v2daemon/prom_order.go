package v2daemon

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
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

type promHeadAdmission struct {
	metrics         *prommetrics.Owner
	route           prommetrics.WriteRoute
	tenant          string
	receipt         promReceiptBatch
	otlp            bool
	minimum, cutoff int64
	maximum         int64
	hasMax          bool
	head            *promHeadCensus
	headChanges     []byte
	lateProbe       *promLateProbe
	rejected        error
	accepted        *promAcceptedPoints
	batch           []prom.WriteSeries
	ingested        int
}

func (p *PrometheusStore) admitPrometheus(req promRequest, accepted *promAcceptedPoints, limits *prom.WriteLimits, census *promSeriesLimitIndex) (promRequest, error, error) {
	out := req
	maximum, hasMax := p.tenantMax[req.tenant]
	minimum, cutoff := int64(math.MinInt64), int64(math.MinInt64)
	if hasMax {
		minimum = promSubtract(maximum, promHeadHalfBlockMS)
		cutoff = promSubtract(maximum, p.window.Milliseconds())
	}
	head := p.headCensus(req.tenant)
	previousMin, previousFloor := head.minimum, head.floor
	a := promHeadAdmission{
		metrics: p.metrics, route: req.writeRoute(),
		tenant: req.tenant, receipt: p.latest.receiptBatch(req.tenant, req.arrival), otlp: req.otlp,
		minimum: max(minimum, head.floor), cutoff: cutoff, maximum: maximum, hasMax: hasMax,
		head: head, lateProbe: new(promLateProbe), accepted: accepted, batch: make([]prom.WriteSeries, 0, len(req.batch)),
	}
	if census == nil {
		for _, series := range req.batch {
			series = p.trimPromSeries(&a, series)
			key := p.latest.encode(series.Name)
			previous, found := p.latest.points[string(key)]
			if err := p.appendPromSeries(&a, series, key, previous, found); err != nil {
				return out, a.rejected, err
			}
		}
	} else {
		for _, series := range req.batch {
			series = p.trimPromSeries(&a, series)
			key := p.latest.encode(series.Name)
			previous, found := p.latest.points[string(key)]
			occupied := head.contains(key, previous.Timestamp, found)
			if !req.otlp && !occupied && len(series.Data)+len(series.Samples) != 0 {
				if err := p.checkSeriesLimit(census, limits, req.tenant, series.Name); err != nil {
					a.reject(err)
					a.metrics.Reject(a.route, prommetrics.SeriesLimit, len(series.Data)+len(series.Samples))
					continue
				}
			}
			if err := p.appendPromSeries(&a, series, key, previous, found); err != nil {
				return out, a.rejected, err
			}
			if !occupied {
				latest, found := p.latest.points[string(key)]
				if head.contains(key, latest.Timestamp, found) {
					census.add(series.Name)
				}
			}
		}
	}
	a.receipt.publish()
	out.batch, out.ingested = a.batch, a.ingested
	if a.hasMax {
		p.finishPromHead(&out, head, previousMin, previousFloor, a.maximum, a.headChanges)
		p.noteTenantMax(req.tenant, a.maximum, true)
	} else if len(a.headChanges) != 0 {
		p.finishPromHead(&out, head, previousMin, previousFloor, math.MinInt64, a.headChanges)
	}
	return out, a.rejected, nil
}

func (a *promHeadAdmission) reject(err error) {
	if a.rejected == nil {
		a.rejected = err
	}
}

func (a *promHeadAdmission) noteLatest(timestamp int64) {
	if !a.hasMax || timestamp > a.maximum {
		a.maximum, a.hasMax = timestamp, true
	}
}

func (p *PrometheusStore) trimPromSeries(a *promHeadAdmission, series prom.WriteSeries) prom.WriteSeries {
	if cutover, ok := p.cutover[a.tenant]; ok {
		var rejected error
		before := len(series.Data) + len(series.Samples)
		series, rejected = freezePrometheusHistory(a.tenant, series, cutover)
		a.reject(rejected)
		a.metrics.Reject(a.route, prommetrics.HistoryCutover, before-len(series.Data)-len(series.Samples))
	}
	return series
}

func (p *PrometheusStore) appendPromSeries(a *promHeadAdmission, series prom.WriteSeries, key []byte, previous promLatestPoint, found bool) error {
	latest := previous.Point
	hadPoint := found
	headAppend := newPromHeadAppend()
	if len(series.Samples) != 0 {
		admitted, last, ingested, rejected, err := p.admitTyped(a.tenant, series, key, previous, found, a.minimum, a.cutoff, a.accepted, a.receipt, a.otlp, &headAppend, a)
		a.reject(rejected)
		if err != nil {
			return err
		}
		a.ingested += ingested
		wrote := len(admitted.Samples) != 0
		a.head.update(&a.headChanges, key, series.Name, headAppend, previous.Timestamp, last, hadPoint, wrote)
		if wrote {
			a.batch = append(a.batch, admitted)
			a.noteLatest(last)
		}
		return nil
	}

	series.Data = appendCreatedFloat(series.Data, series.Created, a.minimum, latestTime(latest, found))
	latestHistogram := p.latest.histograms[string(key)] != nil
	duplicate := false
	data := series.Data[:0]
	var late prom.LateSamples
	var timestamps promTimestampProbe
	var hits []prompart.FloatProbeHit
	probed := false
	for i, point := range series.Data {
		switch {
		case found && point.Timestamp == latest.Timestamp && point.Timestamp >= a.minimum:
			if latestHistogram && a.rejected == nil {
				a.rejected = promWriteError(a.tenant, series.Name, point.Timestamp,
					"duplicate sample for timestamp: overrides not allowed", "sample-duplicate-timestamp")
			} else if math.Float64bits(point.Value) != math.Float64bits(latest.Value) && a.rejected == nil {
				a.rejected = promWriteError(a.tenant, series.Name, point.Timestamp,
					fmt.Sprintf("duplicate sample for timestamp %d; overrides not allowed: existing %g, new value %g",
						point.Timestamp, latest.Value, point.Value), "sample-duplicate-timestamp")
			}
			if !latestHistogram && math.Float64bits(point.Value) == math.Float64bits(latest.Value) {
				duplicate = true
				a.ingested++
			} else {
				a.metrics.Reject(a.route, prommetrics.DuplicateTime, 1)
			}
			continue
		case (point.Timestamp < a.minimum || found && point.Timestamp < latest.Timestamp) &&
			(p.window == 0 || point.Timestamp < a.cutoff):
			if a.rejected == nil {
				a.rejected = p.promOutOfOrderError(a.tenant, series.Name, point.Timestamp, a.minimum, a.otlp)
			}
			a.metrics.Reject(a.route, prommetrics.OutOfOrder, 1)
			headAppend.empty = p.window > 0
			continue
		case point.Timestamp >= a.minimum && (!found || point.Timestamp > latest.Timestamp):
			latest, found, latestHistogram = point, true, false
			headAppend.first = min(headAppend.first, point.Timestamp)
		default:
			if p.window == 0 || point.Timestamp < a.cutoff || found && point.Timestamp == latest.Timestamp {
				continue
			}
			if p.archive.policy == nil && (timestamps.containsOrdered(data, point.Timestamp) ||
				a.accepted.contains(series.Name, point.Timestamp, previous.Timestamp, hadPoint)) {
				continue
			}
			if !probed && a.lateProbe != nil {
				probed = true
				hits = p.probePrometheusLate(a, series, series.Data[i:], latest.Timestamp, found, previous.Timestamp, hadPoint)
			}
			keep, err := p.keepPrometheusProbedSample(a, series.Name, point, hits)
			if err != nil {
				return err
			}
			if !keep {
				continue
			}
			late.Append(point.Timestamp)
			if !found || point.Timestamp > latest.Timestamp {
				latest, found, latestHistogram = point, true, false
			}
		}
		data = append(data, point)
	}
	a.ingested += len(data)
	a.head.update(&a.headChanges, key, series.Name, headAppend, previous.Timestamp, latest.Timestamp, hadPoint, len(data) != 0)
	if len(data) == 0 {
		if duplicate {
			p.latest.noteActivity(previous, a.receipt)
		}
		return nil
	}
	if !slices.IsSortedFunc(data, promCompareTime) {
		slices.SortFunc(data, promCompareTime)
	}
	a.batch = append(a.batch, prom.WriteSeries{Name: series.Name, Data: data, Late: late, HeadLabels: series.HeadLabels})
	if prior := a.accepted.points[series.Name]; prior != nil {
		data = append(prior[:len(prior):len(prior)], data...)
	}
	a.accepted.points[series.Name] = data
	if !hadPoint || latest.Timestamp > previous.Timestamp {
		p.latest.advanceTyped(key, previous.advance(latest, a.receipt), nil)
	} else {
		p.latest.noteActivity(previous, a.receipt)
	}
	a.noteLatest(latest.Timestamp)
	return nil
}

type promLateProbe struct {
	times   []int64
	scratch prompart.FloatProbeScratch
}

func (p *PrometheusStore) probePrometheusLate(a *promHeadAdmission, series prom.WriteSeries, remaining []points.Point, latest int64, found bool, intakeMax int64, hadPoint bool) []prompart.FloatProbeHit {
	probe := a.lateProbe
	// The first timestamp already passed the admission checks. For the
	// remainder, in-order points advance the simulated high water exactly.
	// An admitted point below the floor can only affect other points below
	// that floor. Include those timestamps and leave the actual decision to
	// the original, ordered admission loop.
	times := probe.times[:0]
	times = append(times, remaining[0].Timestamp)
	for _, point := range remaining[1:] {
		t := point.Timestamp
		if t < a.minimum || found && t < latest {
			if t >= a.cutoff {
				times = append(times, t)
			}
		} else if !found || t > latest {
			latest, found = t, true
		}
	}
	slices.Sort(times)
	probe.times = slices.Compact(times)
	// The series high water covers the journal's published head and seals.
	// The tenant floor can make a point late even when it is new to this
	// series. Uploaded and archived blocks have independent bounds.
	skipIntake := !hadPoint || probe.times[0] > intakeMax
	hits, err := p.reader.ProbeFloatSamples(context.Background(), a.tenant, series.Name, probe.times, skipIntake, &probe.scratch)
	if err != nil {
		// In the error path, retry in arrival order. A bad source for a
		// later timestamp must not mask an earlier admission decision.
		return nil
	}
	return hits
}

func (p *PrometheusStore) keepPrometheusProbedSample(a *promHeadAdmission, name string, point points.Point, hits []prompart.FloatProbeHit) (bool, error) {
	if hits != nil {
		at, ok := slices.BinarySearch(a.lateProbe.times, point.Timestamp)
		if ok {
			hit := hits[at]
			return !hit.Present || p.archive.policy != nil && !hit.Histogram && point.Value > hit.Value, nil
		}
	}
	return p.keepPrometheusLateSample(a.tenant, name, prom.SelectSample{Timestamp: point.Timestamp, Value: point.Value})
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

// promAcceptedPoints covers the whole journal commit, including repeated
// entries and requests for the same series.
type promAcceptedPoints struct {
	points map[string][]points.Point
	probes map[string]*promTimestampProbe
}

func (a *promAcceptedPoints) contains(name string, ts, previous int64, found bool) bool {
	// The series high water at entry bounds points kept by earlier entries.
	if found && ts > previous {
		return false
	}
	data := a.points[name]
	if len(data) <= promTimestampScanPoints {
		return promScanTimestamp(data, ts)
	}
	probe := a.probes[name]
	if probe == nil {
		if a.probes == nil {
			a.probes = make(map[string]*promTimestampProbe)
		}
		probe = new(promTimestampProbe)
		a.probes[name] = probe
	}
	return probe.contains(data, ts)
}

const (
	promTimestampScanPoints = 8
	promTimestampScanProbes = 4
)

type promTimestampProbe struct {
	scans   int
	indexed int
	set     map[int64]struct{}
}

// Until the first scan, every point in data was appended in ascending order.
// Ordinary appends are above the high water, and possible late inversions
// enter here before they can be kept.
func (p *promTimestampProbe) containsOrdered(data []points.Point, ts int64) bool {
	if len(data) == 0 || p.scans == 0 && ts > data[len(data)-1].Timestamp {
		return false
	}
	return p.contains(data, ts)
}

func (p *promTimestampProbe) contains(data []points.Point, ts int64) bool {
	if p.set == nil {
		if len(data) <= promTimestampScanPoints || p.scans < promTimestampScanProbes {
			p.scans++
			return promScanTimestamp(data, ts)
		}
		p.set = make(map[int64]struct{}, len(data))
	}
	// The prefix already indexed is immutable. Index only additions since
	// the last probe, including points appended on the ordinary path.
	for _, point := range data[p.indexed:] {
		p.set[point.Timestamp] = struct{}{}
	}
	p.indexed = len(data)
	_, ok := p.set[ts]
	return ok
}

func promScanTimestamp(data []points.Point, ts int64) bool {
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

func (p *PrometheusStore) promOutOfOrderError(tenant, name string, ts, minimum int64, otlp bool) error {
	if p.window > 0 {
		err := promWriteError(tenant, name, ts, "the sample has been rejected because another sample with a more recent timestamp has already been ingested and this sample is beyond the out-of-order time window of "+model.Duration(p.window).String(), "sample-timestamp-too-old")
		if otlp {
			return err
		}
		return &promIngesterError{fmt.Sprintf("send data to ingesters: failed pushing to ingester %s: %s (sampled 1/10)", p.ingesterID, err)}
	}
	if ts < minimum {
		return promWriteError(tenant, name, ts, "the sample has been rejected because its timestamp is too old", "sample-timestamp-too-old")
	}
	return promWriteError(tenant, name, ts, "the sample has been rejected because another sample with a more recent timestamp has already been ingested and out-of-order samples are not allowed", "sample-out-of-order")
}
