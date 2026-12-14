package amruntime

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/NYTimes/gziphandler"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
)

const operatorPrefix = "/multitenant_alertmanager/"

const (
	operatorStarting uint32 = iota
	operatorRunning
	operatorDegraded
	operatorStopping
)

type OperatorOptions struct {
	// ListTenants inventories persisted configurations in all-tenants mode.
	// An explicit allowlist already supplies the scope in other modes.
	ListTenants func(context.Context) ([]string, error)
}

type operatorState struct {
	listTenants  func(context.Context) ([]string, error)
	started      time.Time
	reconciledAt atomic.Int64
	phase        atomic.Uint32
}

func (s *operatorState) reconciled(healthy bool, now time.Time) {
	if healthy {
		s.reconciledAt.Store(now.UnixNano())
		s.phase.Store(operatorRunning)
		return
	}
	if s.phase.Load() != operatorStarting {
		s.phase.Store(operatorDegraded)
	}
}

// OperatorHandler is for a dedicated loopback listener behind the operator
// gateway. The gateway authorizes the caller and removes caller-supplied scope
// and peer headers. Public and peer listeners use their own handlers.
func (r *Runtime) OperatorHandler() http.Handler {
	if r.operator == nil {
		return http.NotFoundHandler()
	}
	ring := gziphandler.GzipHandler(http.HandlerFunc(r.operatorRing))
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var view http.Handler
		switch req.URL.Path {
		case operatorPrefix + "status":
			view = http.HandlerFunc(r.operatorStatus)
		case operatorPrefix + "configs":
			view = http.HandlerFunc(r.operatorConfigs)
		case operatorPrefix + "ring":
			view = ring
		default:
			http.NotFound(w, req)
			return
		}
		if len(req.Header.Values(alertsapi.TenantHeader)) != 0 ||
			len(req.Header.Values(alertsapi.PeerSignature)) != 0 {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		if req.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		// A gateway should never cache an inventory across authorization changes.
		w.Header().Set("Cache-Control", "no-store")
		view.ServeHTTP(w, req)
	})
}

func (r *Runtime) operatorStatus(w http.ResponseWriter, _ *http.Request) {
	state := "Starting"
	switch r.operator.phase.Load() {
	case operatorRunning, operatorDegraded:
		state = "Running"
	case operatorStopping:
		state = "Stopping"
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = fmt.Fprintf(w, `<!doctype html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Alertmanager Status</title>
</head>
<body>
<h1>Alertmanager Status: %s</h1>
</body>
</html>`, state)
}
