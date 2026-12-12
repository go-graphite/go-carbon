package downsize

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
)

func TestReadyLiveReadBoundsRestartRetries(t *testing.T) {
	const store = "http://store:4242"
	info, err := (&protov3.MultiMetricsInfoResponse{Metrics: []*protov3.MetricsInfoResponse{{Name: "metric"}}}).MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		read func(context.Context, *syncLiveBackend) error
	}{
		{"process", func(ctx context.Context, b *syncLiveBackend) error {
			_, err := b.Process(ctx, store, 7007)
			return err
		}},
		{"policy", func(ctx context.Context, b *syncLiveBackend) error {
			_, err := b.Policies(ctx, store, []string{"metric"})
			return err
		}},
		{"readback", func(ctx context.Context, b *syncLiveBackend) error {
			_, err := b.Readback(ctx, store, "metric", 60, 120)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newSyncLiveBackend(syncLiveOptions{carbonPort: 8080})
				b.readTimeout = 5 * time.Second
				b.retryTick = time.Second
				calls, failed := 0, 0
				b.client.Transport = syncInfoRoundTrip(func(*http.Request) (*http.Response, error) {
					calls++
					if tc.name == "policy" && calls == 1 {
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(info))}, nil
					}
					failed++
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("unavailable"))}, nil
				})
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				if err := tc.read(ctx, b); !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					t.Fatalf("read err = %v, parent err = %v; want the read's own deadline", err, ctx.Err())
				}
				if failed < 2 || b.waiting.Load() != 0 {
					t.Fatalf("failed attempts = %d, active waits = %d; want retries and no leaked wait", failed, b.waiting.Load())
				}
			})
		})
	}
}

func TestReadyReadbackEmptyRenderIsMissingCoverage(t *testing.T) {
	b := newSyncLiveBackend(syncLiveOptions{})
	b.client.Transport = syncInfoRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("[]"))}, nil
	})
	w := syncRange{"gap", 60, 120}
	series, err := b.Readback(t.Context(), "http://store:4242", "metric", w.From, w.Until)
	if err != nil {
		t.Fatal(err)
	}
	row, failure := readyCompareSeries(syncSeries{60, 60, []float64{1}}, series, w, 0, true)
	if row.Missing != 1 || failure.FirstDifferingTimestamp != 60 {
		t.Fatalf("counts=%+v failure=%+v", row, failure)
	}
}
