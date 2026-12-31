package amruntime

import (
	"bytes"
	"net/http"
	"regexp"
	"strings"
)

// The v2 API now includes the names of muting intervals in alert status.
// Match the JSON array or null emitted by the generated model. User-supplied
// labels and annotations have string values, so they cannot match.
var mutedByField = regexp.MustCompile(`,"mutedBy":(?:null|\[(?:"(?:[^"\\]|\\.)*"(?:,"(?:[^"\\]|\\.)*")*)?\])`)

func serveMimirAPI(handler http.Handler, w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	v1 := strings.HasPrefix(path, Prefix+"/api/v1/")
	al := path == Prefix+"/api/v2/alerts" || path == Prefix+"/api/v2/alerts/groups"
	sil := path == Prefix+"/api/v2/silences" || strings.HasPrefix(path, Prefix+"/api/v2/silence/")
	if !v1 && (req.Method != http.MethodGet || (!al && !sil)) {
		handler.ServeHTTP(w, req)
		return
	}

	// The stock handler validates parameters and computes the response. Adapt
	// the Mimir wire shape for these routes after it finishes writing.
	response := &apiResponse{ResponseWriter: w}
	handler.ServeHTTP(response, req)
	if response.status == 0 {
		response.status = http.StatusOK
	}
	body := response.body.Bytes()
	switch {
	case v1 && response.status == http.StatusGone:
		body = bytes.Replace(body, []byte("version 0.27.0"), []byte("version 0.28.0"), 1)
	case response.status == http.StatusOK && req.Method == http.MethodGet && (al || sil):
		body = bytes.TrimSuffix(body, []byte("\n"))
		if al {
			body = mutedByField.ReplaceAll(body, nil)
		}
	}
	w.Header().Del("Content-Length")
	w.WriteHeader(response.status)
	if len(body) != 0 {
		_, _ = w.Write(body)
	}
}

type apiResponse struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

func (w *apiResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *apiResponse) Write(body []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.body.Write(body)
}
