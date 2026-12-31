package prometheus

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	metrics "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"
)

func TestWriteInflightRequestLimit(t *testing.T) {
	configured := 3
	for _, tc := range []struct {
		name  string
		limit *int
		want  int
	}{
		{name: "default", want: 32},
		{name: "configured", limit: &configured, want: configured},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := metrics.NewPedanticRegistry()
			m, err := prommetrics.NewOwner(reg)
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{}, tc.want+1)
			durable := make(chan struct{})
			sink := appendFunc(func(context.Context, string, []prom.WriteSeries) (error, error) {
				entered <- struct{}{}
				<-durable
				return nil, nil
			})
			rcv, err := New(Options{Listen: "127.0.0.1:0", MaxInflightRequests: tc.limit, Metrics: m}, sink)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(rcv.Stop)
			release := sync.OnceFunc(func() { close(durable) })
			defer release()

			const metric = "prom_write_inflight_request_limit"
			expected := fmt.Sprintf("# HELP %[1]s Maximum number of concurrent remote-write and OTLP requests admitted by the receiver.\n# TYPE %[1]s gauge\n%[1]s %[2]d\n", metric, tc.want)
			if err := testutil.GatherAndCompare(reg, strings.NewReader(expected), metric); err != nil {
				t.Fatal(err)
			}

			body := remoteWrite(t, prompb.TimeSeries{
				Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
				Samples: []prompb.Sample{{Timestamp: time.Now().UnixMilli(), Value: 1}},
			})
			finished := make(chan *httptest.ResponseRecorder, tc.want+1)
			push := func() {
				w := httptest.NewRecorder()
				rcv.server.Handler.ServeHTTP(w, writeRequest("one", "", body))
				finished <- w
			}
			for range tc.want {
				go push()
			}
			for range tc.want {
				select {
				case <-entered:
				case w := <-finished:
					t.Fatalf("request finished before admission: %d %q", w.Code, w.Body)
				}
			}
			go push()
			select {
			case <-entered:
				t.Fatal("request beyond the limit was admitted")
			case w := <-finished:
				if w.Code != http.StatusServiceUnavailable || w.Body.String() != "durable write unavailable\n" ||
					w.Header().Get("Retry-After") != "1" {
					t.Fatalf("overload returned %d %q with Retry-After %q", w.Code, w.Body, w.Header().Get("Retry-After"))
				}
			}
			release()
			for range tc.want {
				w := <-finished
				if w.Code != http.StatusOK || w.Body.Len() != 0 {
					t.Fatalf("admitted request returned %d %q", w.Code, w.Body)
				}
			}
			push()
			if w := <-finished; w.Code != http.StatusOK || w.Body.Len() != 0 {
				t.Fatalf("request after release returned %d %q", w.Code, w.Body)
			}
		})
	}
}
