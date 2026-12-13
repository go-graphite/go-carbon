package rulesapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/NYTimes/gziphandler"
)

// The upstream wrapper supplies the default 1400-byte threshold and encodes
// responses. Negotiate wildcard and identity rejection before calling it.
func compressed(next http.Handler) http.Handler {
	normal := gziphandler.GzipHandler(next)
	noMinimum, _ := gziphandler.GzipHandlerWithOpts(gziphandler.MinSize(0))
	forced := noMinimum(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value := r.Header.Get("Accept-Encoding")
		if value == "" || value == "gzip" || value == "identity" {
			normal.ServeHTTP(w, r)
			return
		}
		codings := encodingQualities(value)
		gzip, specified := codings["gzip"]
		if !specified {
			gzip = codings["*"]
		}
		if !(gzip > 0) {
			w.Header().Add("Vary", "Accept-Encoding")
			next.ServeHTTP(w, r)
			return
		}
		r = r.Clone(r.Context())
		r.Header.Set("Accept-Encoding", "gzip")
		identity, specified := codings["identity"]
		if !specified {
			identity = 1
			if wildcard, set := codings["*"]; set {
				identity = wildcard
			}
		}
		if identity <= 0 {
			forced.ServeHTTP(w, r)
		} else {
			normal.ServeHTTP(w, r)
		}
	})
}

func encodingQualities(header string) map[string]float64 {
	qualities := make(map[string]float64)
	for _, entry := range strings.Split(header, ",") {
		coding, params, _ := strings.Cut(entry, ";")
		quality := 1.0
		valid := true
		for _, parameter := range strings.Split(params, ";") {
			if text, ok := strings.CutPrefix(strings.TrimSpace(parameter), "q="); ok {
				q, err := strconv.ParseFloat(text, 64)
				if err != nil {
					valid = false
					break
				}
				quality = min(1, max(0, q))
			}
		}
		if valid {
			qualities[strings.ToLower(strings.TrimSpace(coding))] = quality
		}
	}
	return qualities
}
