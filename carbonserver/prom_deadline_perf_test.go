package carbonserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

type selectDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (recorder *selectDeadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	recorder.deadlines = append(recorder.deadlines, deadline)
	return nil
}

// spec: Prometheus Select starts the configured write timeout at the first response write and renews it for each streaming write without extending the request deadline.
func TestPerfSelectWriteDeadline(t *testing.T) {
	const timeout = 100 * time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		server := &http.Server{}
		listener := &CarbonserverListener{httpServer: server, writeTimeout: timeout}
		out := &selectDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		ctx := context.WithValue(t.Context(), http.ServerContextKey, server)
		handler := listener.withPromWriteTimeout(func(writer http.ResponseWriter, _ *http.Request) {
			time.Sleep(time.Second)
			if !slices.Equal(out.deadlines, []time.Time{{}}) {
				t.Fatalf("deadlines before the first write: %v", out.deadlines)
			}
			want := time.Now().Add(timeout)
			writer.WriteHeader(http.StatusOK)
			if !slices.Equal(out.deadlines, []time.Time{{}, want}) {
				t.Fatalf("deadlines after the first write: %v, want cleared then %v", out.deadlines, want)
			}
		})
		handler.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
	})
	synctest.Test(t, func(t *testing.T) {
		out := &selectDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		start := time.Now()
		writer := &promWriteTimeoutWriter{
			ResponseWriter: out, controller: http.NewResponseController(out),
			timeout: timeout, streaming: true,
			requestDeadline: start.Add(2 * timeout),
		}
		for attempt := range 3 {
			if attempt > 0 {
				time.Sleep(3 * timeout / 4)
			}
			want := time.Now().Add(timeout)
			if writer.requestDeadline.Before(want) {
				want = writer.requestDeadline
			}
			_, err := writer.Write([]byte("row"))
			selectMust(t, err)
			if len(out.deadlines) != attempt+1 || !out.deadlines[attempt].Equal(want) {
				t.Fatalf("stream deadlines after write %d = %v, want deadline %v", attempt+1, out.deadlines, want)
			}
		}
	})
}
