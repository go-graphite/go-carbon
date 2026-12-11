package carbonserver

import (
	"encoding/json"
	"net/http"

	"github.com/go-graphite/go-carbon/prom"
)

func (l *CarbonserverListener) promUserStatsHandler(w http.ResponseWriter, r *http.Request) {
	if _, ok := promAuxiliaryTenant(w, r); !ok {
		return
	}
	// The sealed listener has no ingestion head or rate counters.
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(prom.UserStats{})
}
