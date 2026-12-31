package carbonserver

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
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

type promAuxiliaryReader interface {
	ReadPromAuxiliary(context.Context, prom.AuxiliaryRequest, bool) (prom.AuxiliaryBatch, error)
	ReadPromNativeMetadata(context.Context, prom.AuxiliaryRequest) ([]prom.MetricMetadata, error)
}

func (l *CarbonserverListener) SetPromAuxiliaryReader(reader promAuxiliaryReader) {
	l.promAuxiliaryReader = reader
}

// SetPromAuxiliaryEnabled enables the auxiliary routes on the Prometheus listener.
// Call it before Listen, after setting the query limits and request timeout.
func (l *CarbonserverListener) SetPromAuxiliaryEnabled(enabled bool) {
	l.promAuxiliaryEnabled = enabled
}

func (l *CarbonserverListener) registerPromAuxiliary(mux *http.ServeMux) {
	mux.HandleFunc("POST "+promExemplarsPath, l.promAuxiliaryHandler)
	mux.HandleFunc("POST "+promMetadataPath, l.promAuxiliaryHandler)
	mux.HandleFunc("GET "+promCardinalityPath, l.withPromWriteTimeout(l.promCardinalityHandler))
	mux.HandleFunc("GET "+promUserStatsPath, l.promUserStatsHandler)
	if l.promAuxiliaryReader != nil {
		mux.HandleFunc("GET /prometheus/api/v1/metadata", l.promNativeMetadata)
		mux.HandleFunc("GET /api/v1/metadata", l.promNativeMetadata)
	}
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
	var raw []byte
	if l.promAuxiliaryReader != nil {
		data, err := l.promAuxiliaryReader.ReadPromAuxiliary(r.Context(), req, r.URL.Path == promMetadataPath)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		raw = prom.AppendAuxiliary(nil, data)
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(raw)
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

func (l *CarbonserverListener) promNativeMetadata(w http.ResponseWriter, r *http.Request) {
	tenant, ok := promAuxiliaryTenant(w, r)
	if !ok {
		return
	}
	req := prom.AuxiliaryRequest{Tenant: tenant, Metric: r.FormValue("metric"), Limit: -1, LimitPerMetric: -1}
	writeError := func(message string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		data, _ := json.Marshal(struct {
			Status string `json:"status"`
			Error  string `json:"error"`
		}{"error", message})
		_, _ = w.Write(data)
	}
	for _, param := range []struct {
		name  string
		value *int32
	}{{"limit", &req.Limit}, {"limit_per_metric", &req.LimitPerMetric}} {
		if raw := r.FormValue(param.name); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 32)
			if err != nil {
				writeError(param.name + " must be a number")
				return
			}
			*param.value = int32(n)
		}
	}
	rows, err := l.promAuxiliaryReader.ReadPromNativeMetadata(r.Context(), req)
	if err != nil {
		writeError(err.Error())
		return
	}
	type metadata struct {
		Type string `json:"type"`
		Help string `json:"help"`
		Unit string `json:"unit"`
	}
	data := make(map[string][]metadata)
	for _, row := range rows {
		data[row.MetricFamilyName] = append(data[row.MetricFamilyName], metadata{
			Type: prom.MetadataTypeName(row.Type), Help: row.Help, Unit: row.Unit,
		})
	}
	writePromOwnerJSON(w, struct {
		Status string                `json:"status"`
		Data   map[string][]metadata `json:"data"`
	}{"success", data}, false)
}
