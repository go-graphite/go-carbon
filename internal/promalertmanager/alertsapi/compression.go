package alertsapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/NYTimes/gziphandler"
)

// configCompression applies the endpoint's wildcard and identity negotiation
// before handing compression and size thresholds to the gzip middleware.
func configCompression(next http.Handler) http.Handler {
	standard := gziphandler.GzipHandler(next)
	withoutMinimum, _ := gziphandler.GzipHandlerWithOpts(gziphandler.MinSize(0))
	forced := withoutMinimum(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accept := r.Header.Get("Accept-Encoding")
		if !strings.Contains(accept, "*") && !strings.Contains(strings.ToLower(accept), "identity") {
			standard.ServeHTTP(w, r)
			return
		}
		gzip, explicitGzip := encodingWeight(accept, "gzip")
		wildcard, hasWildcard := encodingWeight(accept, "*")
		if !explicitGzip {
			gzip = wildcard
		}
		if !(gzip > 0) {
			w.Header().Add("Vary", "Accept-Encoding")
			next.ServeHTTP(w, r)
			return
		}
		identity, hasIdentity := encodingWeight(accept, "identity")
		request := r.Clone(r.Context())
		request.Header.Set("Accept-Encoding", "gzip")
		if (hasIdentity && identity == 0) || (!hasIdentity && hasWildcard && wildcard == 0) {
			forced.ServeHTTP(w, request)
			return
		}
		standard.ServeHTTP(w, request)
	})
}

func encodingWeight(header, name string) (float64, bool) {
	var weight float64
	var present bool
	for _, coding := range strings.Split(header, ",") {
		token, params, _ := strings.Cut(coding, ";")
		if !strings.EqualFold(strings.TrimSpace(token), name) {
			continue
		}
		q := 1.0
		if value, ok := strings.CutPrefix(strings.TrimSpace(params), "q="); ok {
			parsed, err := strconv.ParseFloat(value, 64)
			if err != nil {
				continue
			}
			q = max(0, min(1, parsed))
		}
		weight, present = q, true
	}
	return weight, present
}
