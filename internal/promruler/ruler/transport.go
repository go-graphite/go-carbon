package ruler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/golang/snappy"
	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
)

const maxQueryBytes = 256 << 20

func parseEndpoint(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" ||
		u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("expected an absolute HTTP(S) URL without credentials, query or fragment")
	}
	return u, nil
}

func queryThrough(endpoint, tenant string, timeout time.Duration) rules.QueryFunc {
	client := &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, expr string, ts time.Time) (promql.Vector, error) {
		form := url.Values{"query": {expr}, "time": {ts.UTC().Format(time.RFC3339Nano)}}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Accept", "application/json")
		req.Header.Set(rulesapi.TenantHeader, tenant)
		res, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("rule query: %w", err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			message, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
			return nil, fmt.Errorf("rule query HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(message)))
		}
		return decodeQuery(res.Body)
	}
}

func decodeQuery(body io.Reader) (promql.Vector, error) {
	var reply struct {
		Status string
		Error  string
		Data   struct {
			ResultType string
			Result     json.RawMessage
		}
	}
	limited := &io.LimitedReader{R: body, N: maxQueryBytes + 1}
	dec := json.NewDecoder(limited)
	if err := dec.Decode(&reply); err != nil {
		return nil, fmt.Errorf("decode rule query: %w", err)
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF || limited.N == 0 {
		return nil, errors.New("rule query exceeds response limit or has trailing content")
	}
	if reply.Status != "success" {
		return nil, fmt.Errorf("rule query failed: %s", reply.Error)
	}
	switch reply.Data.ResultType {
	case "scalar":
		var sample model.SamplePair
		if err := json.Unmarshal(reply.Data.Result, &sample); err != nil {
			return nil, err
		}
		return promql.Vector{{T: int64(sample.Timestamp), F: float64(sample.Value)}}, nil
	case "vector":
		var rows []struct {
			Metric    map[string]string
			Value     *model.SamplePair
			Histogram json.RawMessage
		}
		if err := json.Unmarshal(reply.Data.Result, &rows); err != nil {
			return nil, err
		}
		result := make(promql.Vector, 0, len(rows))
		for _, row := range rows {
			if row.Value == nil || len(row.Histogram) != 0 {
				return nil, errors.New("rule query must return float samples, native histograms are unsupported")
			}
			result = append(result, promql.Sample{
				T: int64(row.Value.Timestamp), F: float64(row.Value.Value), Metric: labels.FromMap(row.Metric),
			})
		}
		return result, nil
	default:
		return nil, fmt.Errorf("unsupported rule query result type %q", reply.Data.ResultType)
	}
}

type remoteSink struct {
	client remote.WriteClient
}

func newRemoteSink(endpoint *url.URL, tenant string, timeout time.Duration) (*remoteSink, error) {
	httpConfig := commonconfig.DefaultHTTPClientConfig
	httpConfig.FollowRedirects = false
	client, err := remote.NewWriteClient("ruler", &remote.ClientConfig{
		URL:              &commonconfig.URL{URL: endpoint},
		Timeout:          model.Duration(timeout),
		HTTPClientConfig: httpConfig,
		Headers:          map[string]string{rulesapi.TenantHeader: tenant},
	})
	return &remoteSink{client: client}, err
}

func (s *remoteSink) Appender(ctx context.Context) storage.Appender {
	return &writeAppender{ctx: ctx, client: s.client}
}

type writeAppender struct {
	ctx    context.Context
	client remote.WriteClient
	rows   []prompb.TimeSeries
}

func (a *writeAppender) Append(_ storage.SeriesRef, metric labels.Labels, t int64, v float64) (storage.SeriesRef, error) {
	sample := prompb.Sample{Timestamp: t, Value: v}
	// The generated v1 encoder omits both signs of zero. Explicitly put
	// negative zero on the wire so its bit pattern survives the round trip.
	if bits := math.Float64bits(v); bits == 1<<63 {
		sample.XXX_unrecognized = protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), bits)
	}
	a.rows = append(a.rows, prompb.TimeSeries{
		Labels:  prompb.FromLabels(metric, nil),
		Samples: []prompb.Sample{sample},
	})
	return 0, nil
}

func (a *writeAppender) Commit() error {
	defer a.Rollback()
	if err := a.ctx.Err(); err != nil {
		return err
	}
	if len(a.rows) == 0 {
		return nil
	}
	body, err := (&prompb.WriteRequest{Timeseries: a.rows}).Marshal()
	if err != nil {
		return err
	}
	// Acknowledgement is synchronous. The next rule can query these
	// samples if the configured datasource reads the same visible head.
	_, err = a.client.Store(a.ctx, snappy.Encode(nil, body), 0)
	return err
}

func (a *writeAppender) Rollback() error {
	a.rows = nil
	return nil
}

func (*writeAppender) SetOptions(*storage.AppendOptions) {}

func (*writeAppender) AppendExemplar(storage.SeriesRef, labels.Labels, exemplar.Exemplar) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept exemplars")
}

func (*writeAppender) AppendHistogram(storage.SeriesRef, labels.Labels, int64, *histogram.Histogram, *histogram.FloatHistogram) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept native histograms")
}

func (*writeAppender) UpdateMetadata(storage.SeriesRef, labels.Labels, metadata.Metadata) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept metadata")
}

func (*writeAppender) AppendSTZeroSample(storage.SeriesRef, labels.Labels, int64, int64) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept start timestamps")
}

func (*writeAppender) AppendHistogramSTZeroSample(storage.SeriesRef, labels.Labels, int64, int64, *histogram.Histogram, *histogram.FloatHistogram) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept start timestamps")
}
