package carbonserver

import (
	"net/http"
	"time"

	"github.com/NYTimes/gziphandler"
)

func (listener *CarbonserverListener) withPromWriteTimeout(next http.HandlerFunc) http.HandlerFunc {
	timeout := listener.writeTimeout
	if timeout <= 0 {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		// In-process calls use the same mux. Leave the caller's writer alone.
		server, _ := r.Context().Value(http.ServerContextKey).(*http.Server)
		if server == nil || server != listener.httpServer {
			next(w, r)
			return
		}

		// gziphandler embeds its destination without an Unwrap method.
		raw := w
		switch gz := w.(type) {
		case *gziphandler.GzipResponseWriter:
			raw = gz.ResponseWriter
		case gziphandler.GzipResponseWriterWithCloseNotify:
			raw = gz.ResponseWriter
		}
		controller := http.NewResponseController(raw)
		// Clear the server's deadline before it can expire while selecting.
		if err := controller.SetWriteDeadline(time.Time{}); err != nil {
			next(w, r)
			return
		}
		timed := &promWriteTimeoutWriter{ResponseWriter: w, controller: controller, timeout: timeout}
		next(timed, r)
		timed.start() // Bound net/http's implicit response if the handler wrote nothing.
	}
}

type promWriteTimeoutWriter struct {
	http.ResponseWriter
	controller      *http.ResponseController
	timeout         time.Duration
	streaming       bool
	requestDeadline time.Time
}

func (w *promWriteTimeoutWriter) start() {
	if w.controller == nil {
		return
	}
	deadline := time.Now().Add(w.timeout)
	if !w.requestDeadline.IsZero() && w.requestDeadline.Before(deadline) {
		deadline = w.requestDeadline
	}
	_ = w.controller.SetWriteDeadline(deadline)
	if !w.streaming {
		w.controller = nil
	}
}

func (w *promWriteTimeoutWriter) WriteHeader(status int) {
	w.start()
	w.ResponseWriter.WriteHeader(status)
}

func (w *promWriteTimeoutWriter) Write(body []byte) (int, error) {
	w.start()
	return w.ResponseWriter.Write(body)
}
