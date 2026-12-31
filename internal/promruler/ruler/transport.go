package ruler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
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

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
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

func queryThrough(ctx context.Context, endpoint string, opts Options) (rules.QueryFunc, error) {
	client := &http.Client{
		Timeout:       opts.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	accept := "application/json"
	switch opts.QueryResultFormat {
	case "", "json":
	case "protobuf":
		// Dividing a negative number by +Inf produces negative zero without
		// relying on a sign on a literal zero surviving parser folding.
		res, err := requestQuery(ctx, client, endpoint, opts.Tenant, "vector(-1 / Inf)", time.Now(), queryProtobufMediaType+", application/json;q=0.1")
		if err == nil {
			err = checkQueryProbe(res)
		}
		switch {
		case err == nil:
			accept = queryProtobufMediaType
			opts.Logger.Info("rule query protobuf capability probe passed")
		case ctx.Err() != nil:
			return nil, ctx.Err()
		default:
			opts.Logger.Warn("rule query protobuf capability probe failed, falling back to JSON", "err", err)
		}
	default:
		return nil, fmt.Errorf("unsupported query result format %q (want json or protobuf)", opts.QueryResultFormat)
	}
	return func(ctx context.Context, expr string, ts time.Time) (promql.Vector, error) {
		tenant, checkStatus := opts.Tenant, queryHTTPError
		if sources := federationFromContext(ctx); sources != nil {
			var err error
			tenant, err = sources.queryScope(tenant, opts.FederationGrants)
			if err != nil {
				return nil, err
			}
			checkStatus = federatedHTTPError
		}
		res, err := requestQuery(ctx, client, endpoint, tenant, expr, ts, accept)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if err := checkStatus(res); err != nil {
			return nil, err
		}
		if accept == "application/json" {
			return decodeQuery(res.Body)
		}
		return readQueryProtobuf(res)
	}, nil
}

func requestQuery(ctx context.Context, client *http.Client, endpoint, tenant, expr string, ts time.Time, accept string) (*http.Response, error) {
	form := url.Values{"query": {expr}, "time": {ts.UTC().Format(time.RFC3339Nano)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", accept)
	req.Header.Set(rulesapi.TenantHeader, tenant)
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("rule query: %w", err)
	}
	return res, nil
}

func queryHTTPError(res *http.Response) error {
	if res.StatusCode == http.StatusOK {
		return nil
	}
	message, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return fmt.Errorf("rule query HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(message)))
}

func checkQueryProbe(res *http.Response) error {
	defer res.Body.Close()
	if err := queryHTTPError(res); err != nil {
		return err
	}
	samples, err := readQueryProtobuf(res)
	if err != nil {
		return err
	}
	if len(samples) != 1 || samples[0].H != nil || math.Float64bits(samples[0].F) != 1<<63 {
		return errors.New("protobuf query probe did not preserve negative zero")
	}
	return nil
}

func readQueryProtobuf(res *http.Response) (promql.Vector, error) {
	mediaType, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || mediaType != queryProtobufMediaType {
		return nil, fmt.Errorf("rule query expected protobuf, got content type %q", res.Header.Get("Content-Type"))
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxQueryBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read rule query protobuf: %w", err)
	}
	if len(body) > maxQueryBytes {
		return nil, errors.New("rule query exceeds response limit")
	}
	return decodeQueryProtobuf(body)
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
				return nil, errors.New("JSON rule query must return float samples, native histograms require protobuf")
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

const (
	// DefaultWriteBatchSamples disables the optional sample count limit.
	DefaultWriteBatchSamples = 0
	DefaultWriteBatchBytes   = 8 << 20
)

type writeBatchLimits struct {
	samples, bytes int
}

type remoteSink struct {
	stamp   bool
	client  remote.WriteClient
	limits  writeBatchLimits
	timeout time.Duration
}

func newRemoteSink(endpoint *url.URL, tenant string, timeout time.Duration, limits writeBatchLimits, tokenFile string, stamp bool) (*remoteSink, error) {
	httpConfig := commonconfig.DefaultHTTPClientConfig
	httpConfig.FollowRedirects = false
	if tokenFile != "" {
		httpConfig.Authorization = &commonconfig.Authorization{Type: "Bearer", CredentialsFile: tokenFile}
	}
	client, err := remote.NewWriteClient("ruler", &remote.ClientConfig{
		URL:              &commonconfig.URL{URL: endpoint},
		Timeout:          model.Duration(timeout),
		HTTPClientConfig: httpConfig,
		Headers:          map[string]string{rulesapi.TenantHeader: tenant},
	})
	if err != nil {
		return nil, err
	}
	if stamp {
		client, ok := client.(*remote.Client)
		if !ok {
			return nil, errors.New("remote-write client cannot attach ruler generation stamps")
		}
		client.Client.Transport = rulerWriteTransport{client.Client.Transport}
	}
	return &remoteSink{client: client, limits: limits, timeout: timeout, stamp: stamp}, nil
}

func (s *remoteSink) Appender(ctx context.Context) storage.Appender {
	return &writeAppender{ctx: ctx, sink: s}
}

type writeAppender struct {
	ctx          context.Context
	sink         *remoteSink
	pending      []prompb.TimeSeries
	pendingBytes int
	batches      [][]byte
	err          error
}

func (a *writeAppender) Append(_ storage.SeriesRef, metric labels.Labels, t int64, v float64) (storage.SeriesRef, error) {
	sample := prompb.Sample{Timestamp: t, Value: v}
	// The generated v1 encoder omits both signs of zero. Explicitly put
	// negative zero on the wire so its bit pattern survives the round trip.
	if bits := math.Float64bits(v); bits == 1<<63 {
		sample.XXX_unrecognized = protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), bits)
	}
	return 0, a.appendRow(prompb.TimeSeries{
		Labels:  prompb.FromLabels(metric, nil),
		Samples: []prompb.Sample{sample},
	})
}

func (a *writeAppender) AppendHistogram(_ storage.SeriesRef, metric labels.Labels, t int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	wire, err := (&histogramwire.Histogram{Timestamp: t, Int: h, Float: fh}).Marshal()
	if err != nil {
		a.err = err
		return 0, err
	}
	// The generated v1 encoder elides some signed zeros. Supply the entire
	// encoded histogram while letting the standard encoder frame its message.
	return 0, a.appendRow(prompb.TimeSeries{
		Labels:     prompb.FromLabels(metric, nil),
		Histograms: []prompb.Histogram{{XXX_unrecognized: wire}},
	})
}

func (a *writeAppender) appendRow(row prompb.TimeSeries) error {
	if a.err != nil {
		return a.err
	}
	size := protowire.SizeTag(1) + protowire.SizeBytes(row.Size())
	limits := a.sink.limits
	if !fitsWriteBatch(size, limits.bytes) {
		a.err = fmt.Errorf("remote-write sample exceeds batch byte limit %d", limits.bytes)
		return a.err
	}
	sampleLimitReached := limits.samples > 0 && len(a.pending) == limits.samples
	if sampleLimitReached || !fitsWriteBatch(a.pendingBytes+size, limits.bytes) {
		if err := a.stageBatch(); err != nil {
			a.err = err
			return err
		}
	}
	a.pending = append(a.pending, row)
	a.pendingBytes += size
	return nil
}

// Bound the protobuf and its Snappy-encoded HTTP body. Use the worst-case
// Snappy expansion so enforcing the limit does not require recompression.
func fitsWriteBatch(size, maxBytes int) bool {
	bound := snappy.MaxEncodedLen(size)
	return bound >= 0 && size <= maxBytes && bound <= maxBytes
}

func (a *writeAppender) stageBatch() error {
	if len(a.pending) == 0 {
		return nil
	}
	raw, err := (&prompb.WriteRequest{Timeseries: a.pending}).Marshal()
	if err != nil {
		return err
	}
	a.batches = append(a.batches, snappy.Encode(nil, raw))
	clear(a.pending)
	a.pending = a.pending[:0]
	a.pendingBytes = 0
	return nil
}

func (a *writeAppender) Commit() error {
	defer a.Rollback()
	if err := a.ctx.Err(); err != nil {
		return err
	}
	if a.err != nil {
		return a.err
	}
	if err := a.stageBatch(); err != nil {
		return err
	}
	// Each rule waits for all its batches. A later rule can read the samples
	// through the same visible head only after the sink has acknowledged them.
	for i, body := range a.batches {
		ctx := a.ctx
		if a.sink.stamp {
			tick, ok := ctx.Value(rulerWriteTickKey{}).(*rulerWriteTick)
			if !ok {
				return errors.New("rule writeback is missing its ownership generation")
			}
			ctx = tick.batchContext(ctx)
		}
		if err := a.sink.send(ctx, body); err != nil {
			return fmt.Errorf("remote-write batch %d/%d: %w", i+1, len(a.batches), err)
		}
	}
	return nil
}

func (s *remoteSink) send(ctx context.Context, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for attempt := 0; ; attempt++ {
		if err := rulelease.BeforeEffect(ctx); err != nil {
			return err
		}
		_, err := s.client.Store(ctx, body, attempt)
		var retryable remote.RecoverableError
		if err == nil || attempt == 2 || !errors.As(err, &retryable) {
			return err
		}
		timer := time.NewTimer((100 * time.Millisecond) << attempt)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (a *writeAppender) Rollback() error {
	a.pending = nil
	a.pendingBytes = 0
	a.batches = nil
	a.err = nil
	return nil
}

func (*writeAppender) SetOptions(*storage.AppendOptions) {}

func (*writeAppender) AppendExemplar(storage.SeriesRef, labels.Labels, exemplar.Exemplar) (storage.SeriesRef, error) {
	return 0, errors.New("ruler writeback does not accept exemplars")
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
