package amruntime

import (
	"net/http"
	"path"
	"strings"

	"github.com/NYTimes/gziphandler"

	"github.com/prometheus/alertmanager-legacy-ui/asset"
)

// Mimir 3.0.1 serves the upstream Elm application. Its assets are pinned
// independently of the Alertmanager runtime, which now uses a different UI.
var uiFiles = gziphandler.GzipHandler(http.FileServer(asset.Assets))

func serveUI(w http.ResponseWriter, req *http.Request) bool {
	name := strings.TrimPrefix(req.URL.Path, Prefix)
	switch {
	case name == "/", name == "/favicon.ico", name == "/script.js":
	case strings.HasPrefix(name, "/lib/") && strings.HasPrefix(path.Clean(name), "/lib/"):
	default:
		return false
	}

	if req.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}

	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Expires", "0")
	ui := *req
	url := *req.URL
	url.Path = "/static" + name
	ui.URL = &url
	uiFiles.ServeHTTP(w, &ui)
	return true
}
