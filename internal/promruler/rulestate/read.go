// Package rulestate restores alert clocks from the owner's raw samples.
package rulestate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/storage/remote"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
)

const (
	DefaultOutageTolerance = time.Hour
	DefaultGracePeriod     = 2 * time.Minute
	DefaultResendDelay     = time.Minute

	metricName  = "ALERTS_FOR_STATE"
	maxReadSize = 64 << 20
)

// Reader fetches only the configured owner's samples from a remote-read endpoint.
type Reader struct {
	client           *http.Client
	endpoint, tenant string
	timeout          time.Duration
}

func NewReader(endpoint, tenant string, timeout time.Duration) *Reader {
	return &Reader{
		client: &http.Client{
			Timeout:       timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		endpoint: endpoint, tenant: tenant, timeout: timeout,
	}
}

// Restore runs after two evaluations have populated the current alert instances.
// The whole group gets one request-timeout budget. A rule with unavailable history
// continues from the clock established by those evaluations.
func (r *Reader) Restore(ctx context.Context, group *rules.Group, ts time.Time, outage, grace time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	for _, rule := range group.Rules() {
		alert, ok := rule.(*rules.AlertingRule)
		if !ok {
			continue
		}
		if alert.HoldDuration() >= grace && alert.ActiveAlertsCount() != 0 {
			if err := r.restoreRule(ctx, alert, ts, outage, grace); err != nil {
				group.Logger().Warn("restore alert for-state", labels.AlertName, alert.Name(), "err", err)
			}
		}
		alert.SetRestored(true)
	}
}

func (r *Reader) restoreRule(ctx context.Context, alert *rules.AlertingRule, ts time.Time, outage, grace time.Duration) error {
	// Mimir 3.0.1 selects on the literal configured labels, including
	// templates. It then joins the result on the full expanded instance labels.
	selector := labels.NewBuilder(alert.Labels())
	selector.Set(labels.MetricName, metricName)
	selector.Set(labels.AlertName, alert.Name())
	matchers := make([]*labels.Matcher, 0, alert.Labels().Len()+2)
	selector.Labels().Range(func(l labels.Label) {
		matchers = append(matchers, labels.MustNewMatcher(labels.MatchEqual, l.Name, l.Value))
	})
	query, err := remote.ToQuery(ts.Add(-outage).UnixMilli(), ts.UnixMilli(), matchers, nil)
	if err != nil {
		return err
	}
	result, err := r.read(ctx, query)
	if err != nil {
		return err
	}

	last := make(map[string]prompb.Sample, len(result.Timeseries))
	builder := labels.NewScratchBuilder(0)
	for _, series := range result.Timeseries {
		ls := series.ToLabels(&builder, nil)
		// Check the returned series as well as sending a narrowed selector.
		if !matches(ls, matchers) {
			continue
		}
		key := ls.DropReserved(func(n string) bool { return n == labels.MetricName }).String()
		for _, sample := range series.Samples {
			if sample.Timestamp < query.StartTimestampMs || sample.Timestamp > query.EndTimestampMs {
				continue
			}
			if previous, ok := last[key]; !ok || sample.Timestamp > previous.Timestamp {
				last[key] = sample
			}
		}
	}

	hold := alert.HoldDuration()
	alert.ForEachActiveAlert(func(a *rules.Alert) {
		sample, ok := last[a.Labels.String()]
		if !ok || value.IsStaleNaN(sample.Value) || math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			return
		}
		// Alert rules persist ActiveAt in whole seconds. The Prometheus
		// restore clock also truncates the last sample's timestamp to seconds
		// when computing elapsed pending time and how long the ruler was down.
		activeAt := time.Unix(int64(sample.Value), 0).UTC()
		lastEval := time.Unix(sample.Timestamp/1000, 0).UTC()
		remaining := hold - lastEval.Sub(activeAt)
		switch {
		case remaining <= 0:
			// A previously firing instance keeps its activation time.
		case remaining < grace:
			activeAt = ts.Add(grace - hold)
		default:
			activeAt = activeAt.Add(ts.Sub(lastEval))
		}
		a.ActiveAt = activeAt
	})
	return nil
}

func matches(ls labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}

func (r *Reader) read(ctx context.Context, query *prompb.Query) (*prompb.QueryResult, error) {
	wire, err := (&prompb.ReadRequest{
		Queries:               []*prompb.Query{query},
		AcceptedResponseTypes: []prompb.ReadRequest_ResponseType{prompb.ReadRequest_SAMPLES},
	}).Marshal()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(snappy.Encode(nil, wire)))
	if err != nil {
		return nil, err
	}
	req.Header.Set(rulesapi.TenantHeader, r.tenant)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Read-Version", "0.1.0")
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("remote read HTTP %d", resp.StatusCode)
	}
	wire, err = io.ReadAll(io.LimitReader(resp.Body, maxReadSize+1))
	if err != nil {
		return nil, err
	}
	size, err := snappy.DecodedLen(wire)
	if err != nil {
		return nil, err
	}
	if len(wire) > maxReadSize || size > maxReadSize {
		return nil, fmt.Errorf("remote read response exceeds %d bytes", maxReadSize)
	}
	decoded, err := snappy.Decode(nil, wire)
	if err != nil {
		return nil, err
	}
	var result prompb.ReadResponse
	if err := result.Unmarshal(decoded); err != nil {
		return nil, err
	}
	if len(result.Results) != 1 || result.Results[0] == nil {
		return nil, fmt.Errorf("remote read returned %d results for one selector", len(result.Results))
	}
	return result.Results[0], nil
}
