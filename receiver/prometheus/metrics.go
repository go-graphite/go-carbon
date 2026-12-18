package prometheus

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-graphite/go-carbon/internal/prommetrics"
)

func (rcv *Receiver) observeWrite(route prommetrics.WriteRoute, next http.HandlerFunc) http.HandlerFunc {
	if rcv.metrics == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		response := &writeStatus{ResponseWriter: w}
		next(response, r.WithContext(prommetrics.WithArrival(r.Context(), start)))
		// Record the status after the handler has finished writing the body.
		// A handler that aborts the connection never returns here.
		if response.status != 0 && !response.excluded {
			rcv.metrics.ObserveRequest(route, strconv.Itoa(response.status), time.Since(start))
		}
	}
}

// writeStatus retains the first final status. Some compatibility paths call
// WriteHeader twice, and net/http sends only the first final status.
type writeStatus struct {
	http.ResponseWriter
	status   int
	excluded bool
}

func (w *writeStatus) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *writeStatus) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(body)
}

func (w *writeStatus) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func excludeWriteSLI(w http.ResponseWriter) {
	if response, ok := w.(*writeStatus); ok {
		response.excluded = true
	}
}
