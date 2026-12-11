package carbonserver

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

const (
	promCachePath          = "/prom/v1/cache-validate"
	promCacheReadHeader    = "X-Prom-Cache-Read"
	promCacheVersionHeader = "X-Prom-Cache-Version"
	promCacheLayout        = "/layout"
)

type promCacheRead struct {
	Start, End *int64
	Matchers   []prom.Matcher
	Version    *string
}

func cacheLimitsKey(limits promwire.QueryLimits) string {
	return strconv.FormatInt(limits.MaxFetchedSeries, 10) + "/" +
		strconv.FormatInt(limits.MaxFetchedChunks, 10)
}

func promSelectCacheVersion(r *http.Request, parts *prompart.Reader, tenant string, limits promwire.QueryLimits) string {
	mode := r.Header.Get(promCacheReadHeader)
	if mode != "1" && mode != "2" {
		return ""
	}
	version := parts.CacheVersion(tenant, limits.MaxSamples)
	if version == "" {
		return ""
	}
	if mode == "2" || limits != (promwire.QueryLimits{}) {
		version += promCacheLayout
	}
	return version + "~" + cacheLimitsKey(limits)
}

func (listener *CarbonserverListener) promCacheValidate(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenants := r.Header.Values("X-Scope-OrgID")
	if len(tenants) != 1 || strings.TrimSpace(tenants[0]) == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 128<<10))
	var reads []promCacheRead
	if err != nil || json.Unmarshal(body, &reads) != nil || len(reads) == 0 || len(reads) > 128 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	for _, read := range reads {
		if read.Start == nil || read.End == nil || *read.Start > *read.End || read.Version == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, matcher := range read.Matchers {
			if _, err := matcher.Compile(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
	}

	tenant := tenants[0]
	parts, ok := listener.promSource(tenant).(*prompart.Reader)
	if !ok {
		w.WriteHeader(http.StatusConflict)
		return
	}
	limits := listener.promQueryLimits.ForTenant(tenant)
	version := parts.CacheVersion(tenant, limits.MaxSamples)
	if version == "" {
		w.WriteHeader(http.StatusConflict)
		return
	}
	key := "~" + cacheLimitsKey(limits)
	plain, layout := version+key, version+promCacheLayout+key
	for _, read := range reads {
		if *read.Version != layout && (*read.Version != plain || limits != (promwire.QueryLimits{})) {
			w.WriteHeader(http.StatusConflict)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
