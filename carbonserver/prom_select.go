package carbonserver

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"go.uber.org/zap"
)

const promSelectPath = "/prom/v1/select"

// SetPromParts selects the read-only Prometheus listener. Call it before
// Listen. The listener owns the reader and closes it after draining requests.
func (listener *CarbonserverListener) SetPromParts(reader *prompart.Reader) {
	listener.promParts = reader
}

func (listener *CarbonserverListener) promSelectHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "invalid select request body", http.StatusBadRequest)
		return
	}
	req, err := prom.DecodeSelectRequest(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if tenants := r.Header.Values("X-Scope-OrgID"); len(tenants) > 1 || len(tenants) == 1 && tenants[0] != req.Tenant {
		http.Error(w, "tenant header and select request disagree", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if listener.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, listener.requestTimeout)
		defer cancel()
	}
	series, err := listener.promParts.Select(ctx, req)
	if err == nil {
		err = prom.ValidateSelectResponse(ctx, series)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "select deadline exceeded", http.StatusGatewayTimeout)
		return
	case errors.Is(err, prom.ErrInvalidSelect):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case errors.Is(err, prom.ErrUnsupportedValue), errors.Is(err, prom.ErrSelectFrameSize):
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	case err != nil:
		listener.logger.Error("Prometheus select failed", zap.Error(err))
		http.Error(w, "sealed Prometheus data unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", prom.SelectContentType)
	if err := prom.WriteSelectResponse(ctx, w, series); err != nil {
		// Abort a partial response. A truncated series stream must never
		// masquerade as a successful select with fewer series.
		panic(http.ErrAbortHandler)
	}
}
