// Package amruntime runs an independent Alertmanager for each allowed tenant.
package amruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const Prefix = "/alertmanager"

type Options struct {
	Store           alertstore.Store
	Tenants         []string
	ExternalURL     *url.URL
	ShadowAddress   string
	PollInterval    time.Duration
	PersistInterval time.Duration
	Retention       time.Duration
	Logger          *slog.Logger
}

type Runtime struct {
	opts Options

	mu      sync.RWMutex
	tenants map[string]*tenantRuntime
	now     func() time.Time
}

func New(opts Options) (*Runtime, error) {
	if opts.Store.Bucket == nil || len(opts.Tenants) == 0 || opts.ExternalURL == nil {
		return nil, errors.New("Alertmanager requires a bucket, tenant allowlist and external URL")
	}
	if opts.PollInterval <= 0 || opts.PersistInterval <= 0 || opts.Retention <= 0 {
		return nil, errors.New("Alertmanager runtime intervals must be positive")
	}
	if opts.ShadowAddress != "" {
		address, err := netip.ParseAddrPort(opts.ShadowAddress)
		if err != nil || !address.Addr().IsLoopback() || address.Port() == 0 {
			return nil, errors.New("shadow webhook address must be a loopback IP and nonzero port")
		}
		opts.ShadowAddress = address.String()
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	tenants := make(map[string]*tenantRuntime, len(opts.Tenants))
	for _, id := range opts.Tenants {
		if err := alertstore.ValidateTenant(id); err != nil {
			return nil, err
		}
		if _, ok := tenants[id]; ok {
			return nil, fmt.Errorf("duplicate Alertmanager tenant %q", id)
		}
		tenants[id] = nil
	}
	return &Runtime{opts: opts, tenants: tenants, now: time.Now}, nil
}

func (r *Runtime) Handler(limits alertsapi.Limits) http.Handler {
	config := alertsapi.New(r.opts.Store, limits)
	tenantConfig := r.withAllowedTenant(func(w http.ResponseWriter, req *http.Request, _ string) {
		config.ServeHTTP(w, req)
	})
	tenantRuntime := r.withAllowedTenant(r.serveTenant)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.URL.Path == alertsapi.ConfigPath:
			tenantConfig.ServeHTTP(w, req)
		case req.URL.Path == "/ready" || req.URL.Path == Prefix || strings.HasPrefix(req.URL.Path, Prefix+"/"):
			tenantRuntime.ServeHTTP(w, req)
		default:
			http.NotFound(w, req)
		}
	})
}

func (r *Runtime) withAllowedTenant(next func(http.ResponseWriter, *http.Request, string)) http.Handler {
	return alertsapi.WithTenant(func(w http.ResponseWriter, req *http.Request, id string) {
		r.mu.RLock()
		_, allowed := r.tenants[id]
		r.mu.RUnlock()
		if !allowed {
			http.Error(w, "the Alertmanager is not configured", http.StatusPreconditionFailed)
			return
		}
		next(w, req, id)
	})
}

func (r *Runtime) serveTenant(w http.ResponseWriter, req *http.Request, id string) {
	r.mu.RLock()
	t := r.tenants[id]
	r.mu.RUnlock()
	readyPath := req.URL.Path == "/ready" || req.URL.Path == Prefix+"/-/ready"
	if t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		if !t.closed {
			switch {
			case readyPath:
				if req.Method != http.MethodGet && req.Method != http.MethodHead {
					w.Header().Set("Allow", "GET, HEAD")
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				_, _ = w.Write([]byte("OK"))
			case req.URL.Path == Prefix ||
				(req.Method == http.MethodGet && req.URL.Path == Prefix+"/api/v2"):
				location := req.URL.Path + "/"
				if req.URL.RawQuery != "" {
					location += "?" + req.URL.RawQuery
				}
				http.Redirect(w, req, location, http.StatusMovedPermanently)
			case unsupportedMethod(req):
				http.Error(w, "route not supported by distributor", http.StatusNotFound)
			default:
				serveMimirAPI(t.handler, w, req)
			}
			return
		}
	}
	if readyPath {
		http.Error(w, "Alertmanager not ready", http.StatusServiceUnavailable)
		return
	}
	http.Error(w, "the Alertmanager is not configured", http.StatusPreconditionFailed)
}

// Mimir's distributor rejects unsupported methods before the stock API.
func unsupportedMethod(req *http.Request) bool {
	endpoint, v2 := strings.CutPrefix(req.URL.Path, Prefix+"/api/v2")
	if !v2 || (endpoint != "" && !strings.HasPrefix(endpoint, "/")) {
		return false
	}
	switch req.Method {
	case http.MethodGet:
		return false
	case http.MethodPost:
		return endpoint != "/alerts" && endpoint != "/silences"
	case http.MethodDelete:
		id, silence := strings.CutPrefix(endpoint, "/silence/")
		return !silence || id == "" || strings.Contains(id, "/")
	default:
		return true
	}
}

// Run reconciles the allowlist and periodically writes current state. After
// cancellation, drain HTTP and wait for Run to return before calling Close.
func (r *Runtime) Run(ctx context.Context) {
	configs := time.NewTicker(r.opts.PollInterval)
	defer configs.Stop()
	checkpoints := time.NewTicker(r.opts.PersistInterval)
	defer checkpoints.Stop()
	maintenance := time.NewTicker(min(max(r.opts.Retention/2, time.Nanosecond), time.Minute))
	defer maintenance.Stop()
	r.reconcile(ctx)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-configs.C:
			r.reconcile(ctx)
		case <-checkpoints.C:
			for id, t := range r.tenants {
				if t != nil {
					r.report(id, "persist checkpoint", t.state.Persist(ctx, r.opts.Store))
				}
			}
		case <-maintenance.C:
			for id, t := range r.tenants {
				if t != nil {
					_, silErr := t.state.Silences.GC()
					_, nflErr := t.state.NotificationLog.GC()
					r.report(id, "expire checkpoint entries", errors.Join(silErr, nflErr))
				}
			}
		}
	}
}

func (r *Runtime) reconcile(ctx context.Context) {
	for id, t := range r.tenants {
		if ctx.Err() != nil {
			return
		}
		obj, err := r.opts.Store.GetConfig(ctx, id)
		switch {
		case errors.Is(err, alertstore.ErrNotFound):
			if t != nil {
				t.close()
				r.setTenant(id, nil)
				r.report(id, "delete checkpoint", r.opts.Store.DeleteCheckpoint(ctx, id))
			}
		case err != nil:
			r.report(id, "read configuration", err)
		case t == nil:
			started, err := r.startTenant(ctx, id, obj)
			if err == nil {
				r.setTenant(id, started)
			}
			r.report(id, "start", err)
		default:
			r.report(id, "reload", r.apply(t, id, obj))
		}
	}
}

func (r *Runtime) setTenant(id string, t *tenantRuntime) {
	r.mu.Lock()
	r.tenants[id] = t
	r.mu.Unlock()
}

// Close stops dispatch and persists the resulting state, including successful
// last notifications and completed API writes.
func (r *Runtime) Close(ctx context.Context) error {
	var errs []error
	for id, t := range r.tenants {
		if t == nil {
			continue
		}
		t.close()
		r.setTenant(id, nil)
		if err := t.state.Persist(ctx, r.opts.Store); err != nil {
			errs = append(errs, fmt.Errorf("persist %q checkpoint: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (r *Runtime) report(id, operation string, err error) {
	if err != nil {
		r.opts.Logger.Warn("Alertmanager runtime", "tenant", id, "operation", operation, "err", err)
	}
}
