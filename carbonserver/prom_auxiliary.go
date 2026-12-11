package carbonserver

import (
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/prom"
)

const (
	promExemplarsPath   = "/prom/v1/exemplars"
	promMetadataPath    = "/prom/v1/metadata"
	promCardinalityPath = "/prom/v1/cardinality"
	promUserStatsPath   = "/prom/v1/user_stats"
)

// SetPromAuxiliaryEnabled enables the auxiliary routes on a sealed listener.
// Call it before Listen, after setting the query limits and request timeout.
func (l *CarbonserverListener) SetPromAuxiliaryEnabled(enabled bool) {
	l.promAuxiliaryEnabled = enabled
}

func (l *CarbonserverListener) registerPromAuxiliary(mux *http.ServeMux) {
	mux.HandleFunc("POST "+promExemplarsPath, l.promAuxiliaryHandler)
	mux.HandleFunc("POST "+promMetadataPath, l.promAuxiliaryHandler)
	mux.HandleFunc("GET "+promCardinalityPath, l.promCardinalityHandler)
	mux.HandleFunc("GET "+promUserStatsPath, l.promUserStatsHandler)
}

func (l *CarbonserverListener) promAuxiliaryHandler(w http.ResponseWriter, r *http.Request) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "invalid auxiliary request body", http.StatusBadRequest)
		return
	}
	req, err := prom.DecodeAuxiliaryRequest(b)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if tenants := r.Header.Values("X-Scope-OrgID"); len(tenants) > 1 || len(tenants) == 1 && tenants[0] != req.Tenant {
		http.Error(w, "tenant header and auxiliary request disagree", http.StatusBadRequest)
		return
	}
	// Neither sealed inventory format stores remote-write metadata or exemplars.
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
}

func promAuxiliaryTenant(w http.ResponseWriter, r *http.Request) (string, bool) {
	tenants := r.Header.Values("X-Scope-OrgID")
	if len(tenants) == 0 || len(tenants) == 1 && strings.TrimSpace(tenants[0]) == "" {
		http.Error(w, "no org id", http.StatusUnauthorized)
		return "", false
	}
	if len(tenants) != 1 || !utf8.ValidString(tenants[0]) || strings.Contains(tenants[0], "|") {
		http.Error(w, "invalid tenant", http.StatusBadRequest)
		return "", false
	}
	return tenants[0], true
}
