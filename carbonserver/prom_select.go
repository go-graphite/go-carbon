package carbonserver

import (
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/prometheus/common/model"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"go.uber.org/zap"
)

const (
	promSelectPath      = prom.SelectPath
	promLabelsPath      = "/prom/v1/labels"
	promLabelValuesPath = "/prom/v1/label_values"
)

// SetPromParts selects the read-only Prometheus listener. Call it before
// Listen. The listener owns the reader and closes it after draining requests.
func (listener *CarbonserverListener) SetPromParts(reader *prompart.Reader) {
	listener.promParts = reader
	listener.updatePromRangeKey()
}

// SetPromQueryLimits binds the limit policy before the listener starts.
func (listener *CarbonserverListener) SetPromQueryLimits(policy promwire.QueryLimitPolicy) {
	listener.promQueryLimits = policy
}

// SetPromHistory mounts read-only file buckets for specific tenants. Call
// it before Listen. The listener closes the history after draining queries.
func (listener *CarbonserverListener) SetPromHistory(history *prompart.HistoryReader) {
	listener.promHistory = history
	listener.updatePromRangeKey()
}

func (listener *CarbonserverListener) updatePromRangeKey() {
	if !listener.hasPromSource() {
		listener.promRangeKey = nil
	} else if listener.promRangeKey == nil {
		_, key, err := ed25519.GenerateKey(nil)
		if err == nil {
			listener.promRangeKey = key
		}
	}
}

func (listener *CarbonserverListener) hasPromSource() bool {
	return listener.promParts != nil || listener.promHistory != nil
}

type promReadSource interface {
	SelectWithLimits(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]prom.SelectSeries, error)
	SelectPackedWithLimits(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]prom.SelectSeries, error)
	DiscoverLabels(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]string, error)
}

func (listener *CarbonserverListener) promSource(tenant string) promReadSource {
	if listener.promParts == nil || listener.promHistory.HasTenant(tenant) {
		return listener.promHistory
	}
	return listener.promParts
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
	req, err := promwire.DecodeSelectRequest(body)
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

	if req.Mode != 0 && !isSelect {
		http.Error(w, "window selection requires the sample route", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if listener.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, listener.requestTimeout)
		defer cancel()
	}
	local, _ := ctx.Value(localSelectKey{}).(*localSelectResult)
	zstd := isSelect && acceptsSelectZstd(r.Header.Values("Accept-Encoding"))
	if !isSelect || zstd {
		local = nil
	}
	var series []prom.SelectSeries
	var rangeResult *prom.RangeResult
	var values []string
	var version byte
	limits := listener.promQueryLimits.ForTenant(req.Tenant)
	source := listener.promSource(req.Tenant)
	if isSelect {
		xor := r.Header.Get(prom.SelectChunksHeader) == "xor"
		pack := local != nil && !xor && r.Header.Get(prom.SelectSamplesHeader) == "packed"
		if !xor && listener.promRangeKey != nil && limits == (promwire.QueryLimits{}) &&
			r.Header.Get(prom.SelectAggregateHeader) == prom.SelectRangePushdownMode && prom.CanPushSelectRange(req) {
			series, rangeResult, err = listener.selectPromRange(ctx, source, req)
		} else if pack {
			series, err = source.SelectPackedWithLimits(ctx, req, limits)
		} else {
			series, err = source.SelectWithLimits(ctx, req, limits)
		}
		if err == nil {
			histograms := local != nil || r.Header.Get(prom.SelectHistogramsHeader) == "1"
			series, version, err = preparePromSelect(ctx, series, xor, histograms)
		}
	} else {
		values, err = source.DiscoverLabels(ctx, req, limits)
	}
	if err == nil {
		err = ctx.Err()
	}
	var limitError *prom.LimitError
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "per-tenant limit exceeded: query_timeout (limit: request deadline)", http.StatusGatewayTimeout)
		return
	case errors.As(err, &limitError), errors.Is(err, prom.ErrInvalidSelect):
		if local != nil {
			local.limit = limitError
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case errors.Is(err, promwire.ErrUnsupportedValue), errors.Is(err, promwire.ErrSelectFrameSize):
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	case err != nil:
		listener.logger.Error("Prometheus select failed", zap.Error(err))
		http.Error(w, "sealed Prometheus data unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", promwire.SelectContentType)
	if rangeResult != nil {
		w.Header().Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
		w.Header().Set(prom.SelectAggregateCountsHeader, strconv.FormatInt(rangeResult.Series, 10)+" "+strconv.FormatInt(rangeResult.Samples, 10))
		w.Header().Set(prom.SelectRangeSignatureHeader, rangeResult.Signature)
	}
	if local != nil {
		local.response = &prom.SelectResponse{Series: series, Range: rangeResult}
		w.WriteHeader(http.StatusOK)
		return
	}
	if isSelect {
		if zstd {
			w.Header().Add("Vary", "Accept-Encoding")
		}
		err = writePromSelectResponse(ctx, w, series, version, zstd)
	} else {
		err = promwire.WriteLabelResponse(ctx, w, values)
	}
	if err != nil {
		// Abort a partial response. A truncated series stream must never
		// masquerade as a successful select with fewer series.
		panic(http.ErrAbortHandler)
	}
}

// Decide the representation only after the common reader has merged and
// charged the result. Fallback uses those same rows and never repeats a query.
func preparePromSelect(ctx context.Context, rows []prom.SelectSeries, xor, histograms bool) ([]prom.SelectSeries, byte, error) {
	if xor {
		packed, err := prompart.SelectXOR(ctx, rows)
		if err != nil {
			return nil, 0, err
		}
		if packed != nil {
			version, err := promwire.ValidateSelectEncoding(ctx, packed, false)
			if !errors.Is(err, promwire.ErrSelectFrameSize) {
				return packed, version, err
			}
		}
	}
	version, err := promwire.ValidateSelectEncoding(ctx, rows, histograms)
	return rows, version, err
}

// The source counts and the caller's fallback both use the same raw fetch.
// A declined operation returns those rows through the ordinary sample codec.
func (listener *CarbonserverListener) selectPromRange(ctx context.Context, source promReadSource, req prom.SelectRequest) ([]prom.SelectSeries, *prom.RangeResult, error) {
	raw := req
	raw.Mode = 0
	series, err := source.SelectWithLimits(ctx, raw, promwire.QueryLimits{})
	if err != nil {
		return nil, nil, err
	}
	out, result, err := prom.EvaluateSelectRange(ctx, req, series)
	if result == nil {
		return series, nil, err
	}
	result.Signature, err = prom.SignSelectRangeResult(ctx, req, out, *result, listener.promRangeKey)
	return out, result, err
}
