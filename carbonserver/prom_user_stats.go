package carbonserver

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-graphite/go-carbon/prom"
)

func (l *CarbonserverListener) promUserStatsHandler(w http.ResponseWriter, r *http.Request) {
	tenant, ok := promAuxiliaryTenant(w, r)
	if !ok {
		return
	}
	if l.promOwnerAccounting != nil {
		l.writePromLiveUserStats(w, r, tenant)
		return
	}
	// The sealed listener has no ingestion head or rate counters.
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(prom.UserStats{})
}

func (l *CarbonserverListener) promNativeUserStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if tenant, ok := promOwnerTenant(w, r); ok {
		l.writePromLiveUserStats(w, r, tenant)
	}
}

func (l *CarbonserverListener) writePromLiveUserStats(w http.ResponseWriter, r *http.Request, tenant string) {
	ctx := r.Context()
	if l.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, l.requestTimeout)
		defer cancel()
	}
	stats, err := l.promOwnerAccounting.ReadPromUserStats(ctx, tenant)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writePromOwnerJSON(w, stats, false)
}
