package carbonserver

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/prometheus/common/model"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"go.uber.org/zap"
)

const (
	promSelectPath      = "/prom/v1/select"
	promLabelsPath      = "/prom/v1/labels"
	promLabelValuesPath = "/prom/v1/label_values"
)

// SetPromParts selects the read-only Prometheus listener. Call it before
// Listen. The listener owns the reader and closes it after draining requests.
func (listener *CarbonserverListener) SetPromParts(reader *prompart.Reader) {
	listener.promParts = reader
}

// SetPromQueryLimits binds the limit policy before the listener starts.
func (listener *CarbonserverListener) SetPromQueryLimits(policy prom.QueryLimitPolicy) {
	listener.promQueryLimits = policy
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

	isSelect := r.URL.Path == promSelectPath
	if r.URL.Path == promLabelValuesPath {
		if req.Label == "" {
			http.Error(w, "label required", http.StatusBadRequest)
			return
		}
		if !model.UTF8Validation.IsValidLabelName(req.Label) {
			http.Error(w, "invalid label name", http.StatusBadRequest)
			return
		}
	} else if req.Label != "" {
		http.Error(w, "unexpected label name", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if listener.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, listener.requestTimeout)
		defer cancel()
	}
	var series []prom.SelectSeries
	var values []string
	limits := listener.promQueryLimits.ForTenant(req.Tenant)
	if isSelect {
		series, err = listener.promParts.SelectWithLimits(ctx, req, limits)
		if err == nil {
			err = prom.ValidateSelectResponse(ctx, series)
		}
	} else {
		values, err = listener.promParts.DiscoverLabels(ctx, req, limits)
	}
	if err == nil {
		err = ctx.Err()
	}
	var limitError *prom.QueryLimitError
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "per-tenant limit exceeded: query_timeout (limit: request deadline)", http.StatusGatewayTimeout)
		return
	case errors.As(err, &limitError), errors.Is(err, prom.ErrInvalidSelect):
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
	if isSelect {
		err = prom.WriteSelectResponse(ctx, w, series)
	} else {
		err = prom.WriteLabelResponse(ctx, w, values)
	}
	if err != nil {
		// Abort a partial response. A truncated series stream must never
		// masquerade as a successful select with fewer series.
		panic(http.ErrAbortHandler)
	}
}
