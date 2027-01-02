package ruler

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage/remote"
)

type capturedWrite struct {
	body    []byte
	attempt int
}

type batchTestClient struct {
	calls []capturedWrite
	fail  func(int) error
}

func (c *batchTestClient) Store(_ context.Context, body []byte, attempt int) (remote.WriteResponseStats, error) {
	c.calls = append(c.calls, capturedWrite{body: slices.Clone(body), attempt: attempt})
	if c.fail != nil {
		return remote.WriteResponseStats{}, c.fail(len(c.calls))
	}
	return remote.WriteResponseStats{}, nil
}

func (*batchTestClient) Name() string     { return "test" }
func (*batchTestClient) Endpoint() string { return "test" }

func unpackWrite(t *testing.T, call capturedWrite, limits writeBatchLimits) (prompb.WriteRequest, []byte) {
	t.Helper()
	if len(call.body) > limits.bytes {
		t.Fatalf("compressed body = %d bytes, cap = %d", len(call.body), limits.bytes)
	}
	body, err := snappy.Decode(nil, call.body)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) > limits.bytes {
		t.Fatalf("protobuf = %d bytes, cap = %d", len(body), limits.bytes)
	}
	var req prompb.WriteRequest
	if err := req.Unmarshal(body); err != nil {
		t.Fatal(err)
	}
	samples := 0
	for _, row := range req.Timeseries {
		samples += len(row.Samples) + len(row.Histograms)
	}
	if samples == 0 || (limits.samples > 0 && samples > limits.samples) {
		t.Fatalf("batch samples = %d, cap = %d", samples, limits.samples)
	}
	return req, body
}

// spec: The Prometheus ruler sends 2,001 small recording-rule samples in 1 request with its default batch limits.
func TestPerfWriteBatchDefault(t *testing.T) {
	e := newTestEvaluator(t, nil, nil)
	sink := e.prom.Appendable.(*remoteSink)
	client := &batchTestClient{}
	sink.client = client
	a := sink.Appender(t.Context())

	const count = 2001
	metric := labels.FromStrings("name", "a")
	for i := range count {
		if _, err := a.Append(0, metric, int64(i), 1); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(client.calls) != 1 {
		t.Fatalf("default batch produced %d requests, want 1", len(client.calls))
	}
	req, _ := unpackWrite(t, client.calls[0], writeBatchLimits{bytes: DefaultWriteBatchBytes})
	if len(req.Timeseries) != count {
		t.Fatalf("default batch contains %d samples, want %d", len(req.Timeseries), count)
	}
}

func TestWriteBatchOrderAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &batchTestClient{fail: func(call int) error {
			if call == 2 {
				return remote.RecoverableError{}
			}
			return nil
		}}
		limits := writeBatchLimits{samples: 2, bytes: 4096}
		sink := &remoteSink{client: client, limits: limits, timeout: time.Second}
		a := sink.Appender(t.Context())
		for i, bits := range []uint64{1 << 63, value.StaleNaN, 0x3fd5555555555555, 0, 0x7ff0000000000001} {
			if _, err := a.Append(0, labels.FromStrings("name", "a"), int64(i), math.Float64frombits(bits)); err != nil {
				t.Fatal(err)
			}
		}
		if len(client.calls) != 0 {
			t.Fatal("sent a batch before Commit")
		}
		if err := a.Commit(); err != nil {
			t.Fatal(err)
		}
		calls := client.calls
		if len(calls) != 4 || calls[1].attempt != 0 || calls[2].attempt != 1 || !bytes.Equal(calls[1].body, calls[2].body) || calls[3].attempt != 0 {
			t.Fatalf("unexpected batch attempts: %v", calls)
		}
		var timestamps []int64
		var bits []uint64
		for i, call := range []capturedWrite{calls[0], calls[2], calls[3]} {
			r, _ := unpackWrite(t, call, limits)
			if want := []int{2, 2, 1}[i]; len(r.Timeseries) != want {
				t.Fatalf("batch %d has %d samples, want %d", i, len(r.Timeseries), want)
			}
			for _, row := range r.Timeseries {
				timestamps = append(timestamps, row.Samples[0].Timestamp)
				bits = append(bits, math.Float64bits(row.Samples[0].Value))
			}
		}
		if !slices.Equal(timestamps, []int64{0, 1, 2, 3, 4}) ||
			!slices.Equal(bits, []uint64{1 << 63, value.StaleNaN, 0x3fd5555555555555, 0, 0x7ff0000000000001}) {
			t.Fatalf("remote write order or bits changed: %v %x", timestamps, bits)
		}
	})
}

// spec: The Prometheus ruler keeps each write batch within a configured 180-byte limit.
func TestPerfWriteBatchBytesAndRollback(t *testing.T) {
	client := &batchTestClient{}
	limits := writeBatchLimits{bytes: 180}
	sink := &remoteSink{client: client, limits: limits, timeout: time.Second}
	a := sink.Appender(t.Context())

	appendPoints := func() {
		t.Helper()
		for i := range 3 {
			if _, err := a.Append(0, labels.FromStrings("route", strings.Repeat("x", 60)), int64(i), 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	appendPoints()
	if err := a.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil || len(client.calls) > 0 {
		t.Fatalf("commit after rollback = %v, %d writes", err, len(client.calls))
	}

	appendPoints()
	if _, err := a.Append(0, labels.FromStrings("route", strings.Repeat("x", limits.bytes)), 4, 1); err == nil {
		t.Fatal("oversized sample was accepted")
	}
	if err := a.Commit(); err == nil || len(client.calls) != 0 {
		t.Fatalf("oversized transaction = %v, %d writes", err, len(client.calls))
	}

	appendPoints()
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(client.calls) != 3 {
		t.Fatalf("byte cap produced %d batches, want 3", len(client.calls))
	}
	for i, call := range client.calls {
		r, _ := unpackWrite(t, call, limits)
		if len(r.Timeseries) != 1 || r.Timeseries[0].Samples[0].Timestamp != int64(i) {
			t.Fatalf("batch %d = %v", i, r.Timeseries)
		}
	}
}

func TestWriteBatchStopsAfterFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		calls int
	}{
		{name: "permanent", calls: 1},
		{name: "retry exhausted", calls: 3},
		{name: "canceled", calls: 1},
		{name: "deadline", calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				permanent := errors.New("bad request")
				client := &batchTestClient{fail: func(_ int) error {
					switch tc.name {
					case "permanent":
						return permanent
					case "canceled":
						cancel()
					}
					return remote.RecoverableError{}
				}}
				timeout := time.Second
				if tc.name == "deadline" {
					timeout = 50 * time.Millisecond
				}
				sink := &remoteSink{client: client, limits: writeBatchLimits{samples: 1, bytes: 4096}, timeout: timeout}
				a := sink.Appender(ctx)
				for i := range 2 {
					if _, err := a.Append(0, labels.EmptyLabels(), int64(i), float64(i)); err != nil {
						t.Fatal(err)
					}
				}
				if err := a.Commit(); err == nil || len(client.calls) != tc.calls {
					t.Fatalf("commit = %v, %d calls want %d", err, len(client.calls), tc.calls)
				}
				for i, call := range client.calls {
					if call.attempt != i || !bytes.Equal(client.calls[0].body, call.body) {
						t.Fatalf("sent a new body after a failed batch: %v", client.calls)
					}
				}
			})
		})
	}
}

func TestWriteBatchHistogramBits(t *testing.T) {
	client := &batchTestClient{}
	limits := writeBatchLimits{samples: 1, bytes: 4096}
	sink := &remoteSink{client: client, limits: limits, timeout: time.Second}
	a := sink.Appender(t.Context())
	negativeZero := math.Float64frombits(1 << 63)
	h := &histogram.FloatHistogram{
		Schema: histogram.CustomBucketsSchema, CounterResetHint: histogram.GaugeType,
		ZeroThreshold: negativeZero, ZeroCount: negativeZero,
		Count: 2, Sum: math.Float64frombits(value.StaleNaN),
		PositiveSpans: []histogram.Span{{Length: 2}}, PositiveBuckets: []float64{2, negativeZero},
		CustomValues: []float64{-2, 4},
	}
	if _, err := a.AppendHistogram(0, labels.FromStrings("name", "hist"), -500, nil, h); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(client.calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(client.calls))
	}
	req, raw := unpackWrite(t, client.calls[0], limits)
	if got := req.Timeseries[0]; len(got.Histograms) != 1 || len(got.Samples) != 0 || got.Labels[0].Value != "hist" {
		t.Fatalf("unexpected histogram row: %v", got)
	}
	var decoded histogramwire.Histogram
	err := walkQueryFields(raw, func(row protoField) error {
		return walkQueryFields(row.bytes, func(f protoField) error {
			if f.number == 4 { // TimeSeries.histograms
				return decoded.Unmarshal(f.bytes)
			}
			return nil
		})
	})
	want := histogramwire.Histogram{Timestamp: -500, Float: h}
	if err != nil || !want.Equal(decoded) {
		t.Fatalf("histogram = %+v, %v", decoded, err)
	}
}
