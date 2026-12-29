package carbonserver

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-graphite/go-carbon/internal/prompart"

	"github.com/go-graphite/go-carbon/prom"
)

type localSelectKey struct{}
type localSelectResult struct {
	response *prom.SelectResponse
	limit    *prom.LimitError
}

// InProcessHandler returns the listener's HTTP handler after a successful Listen.
// A direct caller owns the request context and its cancellation.
func (listener *CarbonserverListener) InProcessHandler() http.Handler {
	if listener.httpServer == nil {
		return http.NotFoundHandler()
	}
	return listener.httpServer.Handler
}

// SelectCapabilities reports the optional representations of a sealed listener.
// Call this after configuring the listener, before sharing it with callers.
func (listener *CarbonserverListener) SelectCapabilities() prom.SelectCapabilities {
	if !listener.hasPromSource() {
		return prom.SelectCapabilities{}
	}
	caps := prom.SelectCapabilities{
		InProcess:        true,
		PackedFloats:     true,
		NativeHistograms: true,
		XORChunks:        true,
		Zstd:             true,
		ReadWindows:      true,
		AggregateDemand:  listener.promParts != nil,
		JoinKeyDemand:    listener.promParts != nil,
	}
	if listener.promRangeKey != nil {
		caps.RangePushdown = true
		caps.RangeGroups = listener.promParts != nil
		caps.RangeRateInfo = true
		caps.RangePublicKey = listener.promRangePublicKey
	}
	return caps
}

// SupportsInProcessHistoryCounterRange lets an embedded frontend plan a
// grouped counter read before its first Select. It is not a wire capability.
func (listener *CarbonserverListener) SupportsInProcessHistoryCounterRange(tenant string) bool {
	if listener.promHistory == nil || listener.promRangeKey == nil {
		return false
	}
	history, ok := listener.promSource(tenant).(*prompart.HistoryReader)
	return ok && history.SupportsGroupedRange(tenant, listener.promQueryLimits.ForTenant(tenant))
}

func (listener *CarbonserverListener) promSelectCapabilitiesHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(listener.SelectCapabilities())
}

// SelectInProcess runs the request through the listener's HTTP handler. On a
// typed success it writes the status and returns the owned rows. Range
// results include source counts, contributor runs and rate info and are
// unsigned. Their rows may contain decoded samples or XOR chunks. Read range
// metadata from the result instead of wire headers.
// A tenant limit failure writes its status and diagnostic and also returns the
// typed error. A writer implementing SetSelectHistoryError(error) receives a
// client-safe typed history discovery failure before the HTTP status is written.
// All other results, including wire fallbacks, use w alone.
// Call after a successful Listen, with a server-shaped request.
func (listener *CarbonserverListener) SelectInProcess(w http.ResponseWriter, r *http.Request) (*prom.SelectResponse, *prom.LimitError) {
	var result localSelectResult
	ctx := context.WithValue(r.Context(), localSelectKey{}, &result)
	listener.InProcessHandler().ServeHTTP(w, r.WithContext(ctx))
	return result.response, result.limit
}
