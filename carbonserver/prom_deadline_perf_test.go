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

// The first Select response write starts a 100-millisecond write budget even after 1 second of query work.
func TestPerfSelectDeadlineStartsAtWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &http.Server{}
		listener := &CarbonserverListener{httpServer: server, writeTimeout: 100 * time.Millisecond}
		out := &selectDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		ctx := context.WithValue(t.Context(), http.ServerContextKey, server)
		handler := listener.withPromWriteTimeout(func(writer http.ResponseWriter, _ *http.Request) {
			time.Sleep(time.Second)
			if !slices.Equal(out.deadlines, []time.Time{{}}) {
				t.Fatalf("deadlines before the first write: %v", out.deadlines)
			}
			want := time.Now().Add(100 * time.Millisecond)
			writer.WriteHeader(http.StatusOK)
			if !slices.Equal(out.deadlines, []time.Time{{}, want}) {
				t.Fatalf("deadlines after the first write: %v, want cleared then %v", out.deadlines, want)
			}
		})
		handler.ServeHTTP(out, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
	})
}

// Streaming Select renews its 100-millisecond deadline on each of 3 writes, without extending the request deadline.
func TestPerfSelectStreamRenewsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := &selectDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		start := time.Now()
		writer := &promWriteTimeoutWriter{
			ResponseWriter: out, controller: http.NewResponseController(out),
			timeout: 100 * time.Millisecond, streaming: true,
			requestDeadline: start.Add(225 * time.Millisecond),
		}
		for attempt := range 3 {
			if attempt > 0 {
				time.Sleep(75 * time.Millisecond)
			}
			_, err := writer.Write([]byte("row"))
			selectMust(t, err)
		}
		want := []time.Time{start.Add(100 * time.Millisecond), start.Add(175 * time.Millisecond), start.Add(225 * time.Millisecond)}
		if !slices.Equal(out.deadlines, want) {
			t.Fatalf("stream deadlines = %v, want %v", out.deadlines, want)
		}
	})
}
