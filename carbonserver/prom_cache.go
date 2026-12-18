package carbonserver

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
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

type promCacheVersioner interface {
	CacheVersion(tenant string, maxSamples int64) string
}

type promSnapshotCacheReader interface {
	BeginCacheRead(context.Context, string, int64, int64) (context.Context, string, func())
}

func promSelectCacheVersion(ctx context.Context, source promReadSource, mode, tenant string, end int64, limits promwire.QueryLimits) (context.Context, string, func()) {
	if mode != "1" && mode != "2" {
		return ctx, "", nil
	}
	versioned, ok := source.(promCacheVersioner)
	if !ok {
		return ctx, "", nil
	}
	var version string
	var release func()
	snapshot, mounted := source.(promSnapshotCacheReader)
	if mounted {
		ctx, version, release = snapshot.BeginCacheRead(ctx, tenant, end, limits.MaxSamples)
	} else {
		version = versioned.CacheVersion(tenant, limits.MaxSamples)
	}
	if version == "" {
		return ctx, "", release
	}
	// A mounted token only supports whole-Select reuse.
	if mounted || mode == "2" || limits != (promwire.QueryLimits{}) {
		version += promCacheLayout
	}
	return ctx, version + "~" + cacheLimitsKey(limits), release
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
	var latestEnd int64
	for i, read := range reads {
		if read.Start == nil || read.End == nil || *read.Start > *read.End || read.Version == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if i == 0 || *read.End > latestEnd {
			latestEnd = *read.End
		}
		for _, matcher := range read.Matchers {
			if _, err := matcher.Compile(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
	}

	tenant := tenants[0]
	source := listener.promSource(tenant)
	versioned, ok := source.(promCacheVersioner)
	if !ok {
		w.WriteHeader(http.StatusConflict)
		return
	}
	limits := listener.promQueryLimits.ForTenant(tenant)
	version := versioned.CacheVersion(tenant, limits.MaxSamples)
	if version == "" {
		if cutover, ok := source.(interface {
			CacheVersionBefore(string, int64, int64) string
		}); ok {
			version = cutover.CacheVersionBefore(tenant, latestEnd, limits.MaxSamples)
		}
	}
	if version == "" {
		w.WriteHeader(http.StatusConflict)
		return
	}
	key := "~" + cacheLimitsKey(limits)
	plain, layout := version+key, version+promCacheLayout+key
	_, mounted := source.(promSnapshotCacheReader)
	allowPlain := !mounted && limits == (promwire.QueryLimits{})
	for _, read := range reads {
		if *read.Version != layout && (!allowPlain || *read.Version != plain) {
			w.WriteHeader(http.StatusConflict)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
