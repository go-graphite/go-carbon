package carbonserver

import (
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
		stats, err := l.promOwnerAccounting.ReadPromUserStats(r.Context(), tenant)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writePromOwnerJSON(w, stats, false)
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
	l.promUserStatsHandler(w, r)
}
