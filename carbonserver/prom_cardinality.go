package carbonserver

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"strconv"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func (l *CarbonserverListener) promCardinalityHandler(w http.ResponseWriter, r *http.Request) {
	// GET body generation performs a scan. HEAD should never start one.
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenant, ok := promAuxiliaryTenant(w, r)
	if !ok {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["mode"]) > 1 {
		http.Error(w, "invalid cardinality query", http.StatusBadRequest)
		return
	}
	switch prom.CardinalityMode(query.Get("mode")) {
	case "", prom.CardinalityInMemory, prom.CardinalityActive, prom.CardinalityCombined:
		l.promLiveCardinality(w, r, tenant, prom.CardinalityMode(query.Get("mode")))
	case prom.CardinalitySealed:
		l.promSealedCardinality(w, r, tenant, query)
	default:
		http.Error(w, "invalid cardinality mode", http.StatusBadRequest)
	}
}

func (l *CarbonserverListener) promSealedCardinality(w http.ResponseWriter, r *http.Request, tenant string, query url.Values) {
	maxRows := l.promQueryLimits.ForTenant(tenant).MaxFetchedSeries
	if maxRows <= 0 || l.requestTimeout <= 0 {
		http.Error(w, "sealed cardinality requires a positive source series budget and request timeout", http.StatusBadRequest)
		return
	}
	req := prom.SelectRequest{Tenant: tenant, Start: math.MinInt64, End: math.MaxInt64}
	for key, values := range query {
		switch key {
		case "mode", "match", "start", "end", "limit":
		default:
			http.Error(w, "unknown cardinality parameter", http.StatusBadRequest)
			return
		}
		if len(values) != 1 {
			http.Error(w, "duplicate cardinality parameter", http.StatusBadRequest)
			return
		}
	}
	if query.Has("match") {
		if err := json.Unmarshal([]byte(query.Get("match")), &req.Matchers); err != nil {
			http.Error(w, "invalid cardinality matchers", http.StatusBadRequest)
			return
		}
	}
	for _, bound := range []struct {
		name string
		dst  *int64
	}{{"start", &req.Start}, {"end", &req.End}} {
		if query.Has(bound.name) {
			v, err := strconv.ParseInt(query.Get(bound.name), 10, 64)
			if err != nil {
				http.Error(w, "cardinality bounds must be millisecond timestamps", http.StatusBadRequest)
				return
			}
			*bound.dst = v
		}
	}
	if query.Has("limit") {
		limit, err := strconv.ParseInt(query.Get("limit"), 10, 64)
		if err != nil || limit <= 0 {
			http.Error(w, "cardinality limit must be a positive integer", http.StatusBadRequest)
			return
		}
		maxRows = min(maxRows, limit)
	}
	ctx, cancel := context.WithTimeout(r.Context(), l.requestTimeout)
	defer cancel()

	rows, err := l.promSource(tenant).CardinalityLabels(ctx, req, maxRows)
	if err == nil {
		err = ctx.Err()
	}
	var limitError *promwire.QueryLimitError
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "per-tenant limit exceeded: query_timeout (limit: request deadline)", http.StatusGatewayTimeout)
		return
	case errors.As(err, &limitError), errors.Is(err, prom.ErrInvalidSelect):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case err != nil:
		http.Error(w, "sealed Prometheus data unavailable", http.StatusInternalServerError)
		return
	}

	// Start the response only after the complete scan has passed its budget.
	w.Header().Set("Content-Type", "application/json")
	if err := writePromCardinality(ctx, w, rows); err != nil {
		panic(http.ErrAbortHandler)
	}
}

func writePromCardinality(ctx context.Context, w http.ResponseWriter, rows []labels.Labels) error {
	encoder := json.NewEncoder(w)
	delimiter := byte('[')
	for _, key := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := w.Write([]byte{delimiter}); err != nil {
			return err
		}
		if err := encoder.Encode(prom.CardinalitySeries{Labels: key}); err != nil {
			return err
		}
		delimiter = ','
	}
	if len(rows) == 0 {
		_, err := w.Write([]byte("[]"))
		return err
	}
	_, err := w.Write([]byte("]"))
	return err
}

func (l *CarbonserverListener) promLiveCardinality(w http.ResponseWriter, r *http.Request, tenant string, mode prom.CardinalityMode) {
	if l.promOwnerAccounting == nil {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
		return
	}
	if mode == "" {
		mode = prom.CardinalityInMemory
	}
	rows := make([]prom.CardinalitySeries, 0)
	err := l.promOwnerAccounting.ReadPromCardinality(r.Context(), tenant, mode, func(row prom.CardinalitySeries) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if len(rows) == 0 {
		_, _ = w.Write([]byte("[]"))
		return
	}
	encoder := json.NewEncoder(w)
	_, _ = w.Write([]byte("["))
	for i, row := range rows {
		if i != 0 {
			_, _ = w.Write([]byte(","))
		}
		if err := encoder.Encode(row); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
	_, _ = w.Write([]byte("]"))
}
