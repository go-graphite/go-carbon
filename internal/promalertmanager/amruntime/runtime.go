// Package amruntime runs an independent Alertmanager for each allowed tenant.
package amruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const Prefix = "/alertmanager"

// A stored config with empty YAML selects this receiver without integrations.
const fallbackConfig = `route:
  receiver: empty-receiver
receivers:
  - name: empty-receiver
`

type Options struct {
	Store           alertstore.Store
	Tenants         []string
	AllTenants      bool
	ExternalURL     *url.URL
	ShadowAddress   string
	PollInterval    time.Duration
	PersistInterval time.Duration
	Retention       time.Duration
	Logger          *slog.Logger
	Ownership       *OwnershipOptions
	Peers           *PeerOptions
	Operator        *OperatorOptions
}

type Runtime struct {
	opts Options

	mu      sync.RWMutex
	tenants map[string]*tenantSlot
	now     func() time.Time

	bucket  alertstore.ConditionalBucket
	ownerID string

	replication *replication
	operator    *operatorState
}

// A slot serializes initialization, config changes and checkpoint ownership
// for one tenant. The runtime can serve other tenants while a slot is loaded.
type tenantSlot struct {
	mu      sync.Mutex
	current *tenantRuntime

	grant         grant
	checkpointTag string
	retryAfter    time.Time

	received          receivedPeerState
	retiredGeneration uint64
}

func New(opts Options) (*Runtime, error) {
	hasAllowlist := len(opts.Tenants) != 0
	if opts.Store.Bucket == nil || opts.ExternalURL == nil || hasAllowlist == opts.AllTenants {
		return nil, errors.New("Alertmanager requires a bucket, external URL and either a tenant allowlist or all-tenants mode")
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
	tenants := make(map[string]*tenantSlot, len(opts.Tenants))
	for _, id := range opts.Tenants {
		if err := alertstore.ValidateTenant(id); err != nil {
			return nil, err
		}
		if _, ok := tenants[id]; ok {
			return nil, fmt.Errorf("duplicate Alertmanager tenant %q", id)
		}
		tenants[id] = new(tenantSlot)
	}
	r := &Runtime{opts: opts, tenants: tenants, now: time.Now}
	if opts.Operator != nil {
		if opts.AllTenants && opts.Operator.ListTenants == nil {
			return nil, errors.New("Alertmanager operator view requires an inventory in all-tenants mode")
		}
		r.operator = &operatorState{listTenants: opts.Operator.ListTenants, started: r.now()}
	}
	if opts.Ownership != nil {
		if err := r.enableOwnership(); err != nil {
			return nil, err
		}
	}
	if opts.Peers != nil {
		if r.opts.Ownership == nil {
			return nil, errors.New("peer replication requires checkpoint ownership")
		}
		replication, err := newReplication(*opts.Peers)
		if err != nil {
			return nil, err
		}
		r.replication = replication
		if r.operator != nil {
			for _, peer := range replication.peers {
				peer.operatorAck = new(atomic.Int64)
			}
		}
		r.replication.start()
	}
	return r, nil
}

func (r *Runtime) Handler(limits alertsapi.Limits) http.Handler {
	config := alertsapi.New(r.opts.Store, limits)
	tenantConfig := r.withAllowedTenant(func(w http.ResponseWriter, req *http.Request, id string) {
		if req.Method == http.MethodPost || req.Method == http.MethodDelete {
			// Serialize changes with creation of the fallback config marker.
			slot := r.tenant(id)
			slot.mu.Lock()
			defer slot.mu.Unlock()
			if r.opts.Ownership != nil {
				if slot.current == nil || (slot.grant.tag != "" && !slot.current.authority.active()) {
					r.report(id, "initialize", r.syncOwnedTenant(req.Context(), id, slot, true))
				}
				r.serveOwnedMutation(w, req, id, slot, config, false, req.Method == http.MethodDelete)
				return
			}
		}
		config.ServeHTTP(w, req)
	})
	tenantRuntime := r.withAllowedTenant(r.serveTenant)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.URL.Path == alertsapi.ConfigPath:
			tenantConfig.ServeHTTP(w, req)
		case req.URL.Path == "/ready" && r.opts.AllTenants:
			w.Header().Set("Content-Type", "text/plain")
			_, _ = w.Write([]byte("ready"))
		case req.URL.Path == "/ready" || req.URL.Path == Prefix || strings.HasPrefix(req.URL.Path, Prefix+"/"):
			tenantRuntime.ServeHTTP(w, req)
		default:
			http.NotFound(w, req)
		}
	})
}

func (r *Runtime) withAllowedTenant(next func(http.ResponseWriter, *http.Request, string)) http.Handler {
	return alertsapi.WithTenant(func(w http.ResponseWriter, req *http.Request, id string) {
		if !r.allowedTenant(id) {
			http.Error(w, "the Alertmanager is not configured", http.StatusPreconditionFailed)
			return
		}
		next(w, req, id)
	})
}

func (r *Runtime) allowedTenant(id string) bool {
	if r.opts.AllTenants {
		return true
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, allowed := r.tenants[id]
	return allowed
}

func (r *Runtime) tenant(id string) *tenantSlot {
	r.mu.RLock()
	slot := r.tenants[id]
	r.mu.RUnlock()
	if slot != nil {
		return slot
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	slot = r.tenants[id]
	if slot == nil {
		slot = new(tenantSlot)
		r.tenants[id] = slot
	}
	return slot
}

func (r *Runtime) tenantSlots() map[string]*tenantSlot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.tenants)
}

func (r *Runtime) serveTenant(w http.ResponseWriter, req *http.Request, id string) {
	slot := r.tenant(id)
	slot.mu.Lock()
	if (slot.current == nil && req.URL.Path != "/ready") ||
		(slot.grant.tag != "" && !slot.current.authority.active()) {
		r.report(id, "initialize", r.syncTenant(req.Context(), id, slot, true))
	}
	t := slot.current
	if r.opts.Ownership != nil && req.URL.Path != "/ready" && strings.HasPrefix(req.URL.Path, Prefix+"/api/v2/") &&
		(req.Method == http.MethodPost || req.Method == http.MethodDelete) && !unsupportedMethod(req) {
		defer slot.mu.Unlock()
		handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			serveMimirAPI(t.handler, w, req)
		})
		r.serveOwnedMutation(w, req, id, slot, handler, req.URL.Path != Prefix+"/api/v2/alerts", false)
		return
	}
	if t == nil {
		slot.mu.Unlock()
		if req.URL.Path == "/ready" || req.URL.Path == Prefix+"/-/ready" {
			http.Error(w, "Alertmanager not ready", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "the Alertmanager is not configured", http.StatusPreconditionFailed)
		return
	}
	if r.opts.Ownership != nil && (req.URL.Path == "/ready" || req.URL.Path == Prefix+"/-/ready") && !t.authority.active() {
		slot.mu.Unlock()
		writeOwnershipUnavailable(w)
		return
	}
	t.mu.RLock()
	slot.mu.Unlock()
	defer t.mu.RUnlock()

	switch {
	case req.URL.Path == "/ready" || req.URL.Path == Prefix+"/-/ready":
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
		if !serveUI(w, req) {
			serveMimirAPI(t.handler, w, req)
		}
	}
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

// Run reconciles known tenants and periodically writes current state. After
// cancellation, drain HTTP and wait for Run to return before calling Close.
func (r *Runtime) Run(ctx context.Context) {
	if r.operator != nil {
		defer r.operator.phase.Store(operatorStopping)
	}
	poll := r.opts.PollInterval
	if r.opts.Ownership != nil {
		poll = min(poll, r.opts.Ownership.TTL/6)
	}
	configs := time.NewTicker(poll)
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
			for id, slot := range r.tenantSlots() {
				if ctx.Err() != nil {
					return
				}
				slot.mu.Lock()
				if slot.grant.tag != "" {
					r.report(id, "persist checkpoint", r.persistOwner(context.WithoutCancel(ctx), id, slot))
				} else if t := slot.current; t != nil && r.opts.Ownership == nil {
					r.report(id, "persist checkpoint", t.state.Persist(ctx, r.opts.Store))
				}
				slot.mu.Unlock()
			}
		case <-maintenance.C:
			for id, slot := range r.tenantSlots() {
				slot.mu.Lock()
				if t := slot.current; t != nil {
					_, silErr := t.state.Silences.GC()
					_, nflErr := t.state.NotificationLog.GC()
					r.report(id, "expire checkpoint entries", errors.Join(silErr, nflErr))
				}
				slot.mu.Unlock()
			}
		}
	}
}

func (r *Runtime) reconcile(ctx context.Context) {
	healthy := true
	for id, slot := range r.tenantSlots() {
		if ctx.Err() != nil {
			return
		}
		slot.mu.Lock()
		var err error
		if r.opts.Ownership == nil {
			err = r.syncTenant(ctx, id, slot, false)
		} else if ctx.Err() == nil {
			// Finish the bounded bucket operation before Close flushes and
			// releases ownership. Shutdown must not look like a bucket failure.
			err = r.syncOwnedTenant(context.WithoutCancel(ctx), id, slot, false)
		}
		r.report(id, "reconcile", err)
		healthy = healthy && err == nil
		slot.mu.Unlock()
	}
	if r.operator != nil && ctx.Err() == nil {
		r.operator.reconciled(healthy, r.now())
	}
}

// syncTenant requires the slot lock. The storage API reports an initialized
// fallback tenant as an empty config, while dispatch sees the effective YAML.
func (r *Runtime) syncTenant(ctx context.Context, id string, slot *tenantSlot, initialize bool) error {
	if r.opts.Ownership != nil {
		return r.syncOwnedTenant(ctx, id, slot, initialize)
	}
	obj, err := r.opts.Store.GetConfig(ctx, id)
	switch {
	case errors.Is(err, alertstore.ErrNotFound):
		if slot.current != nil {
			if err := r.opts.Store.DeleteCheckpoint(ctx, id); err != nil {
				return err
			}
			slot.current.close()
			slot.current = nil
		}
		if !initialize {
			return nil
		}
		obj = alertstore.Config{Tenant: id}
		if err := r.opts.Store.PutConfig(ctx, obj); err != nil {
			return err
		}
	case err != nil:
		return err
	}

	if obj.RawConfig == "" {
		obj.RawConfig = fallbackConfig
	}
	if slot.current != nil {
		return r.apply(slot.current, id, obj)
	}
	slot.current, err = r.startTenant(ctx, id, obj, nil, nil)
	return err
}

// Close stops dispatch and persists the resulting state, including successful
// last notifications and completed API writes.
func (r *Runtime) Close(ctx context.Context) error {
	if r.replication != nil {
		r.replication.closing.Store(true)
		defer r.replication.close()
	}
	var errs []error
	for id, slot := range r.tenantSlots() {
		slot.mu.Lock()
		if slot.grant.tag != "" {
			if err := r.stopOwner(ctx, id, slot, true); err != nil {
				errs = append(errs, fmt.Errorf("close %q owner: %w", id, err))
			}
		} else if t := slot.current; t != nil {
			t.close()
			slot.current = nil
			if r.opts.Ownership == nil {
				if err := t.state.Persist(ctx, r.opts.Store); err != nil {
					errs = append(errs, fmt.Errorf("persist %q checkpoint: %w", id, err))
				}
			}
		}
		slot.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (r *Runtime) report(id, operation string, err error) {
	if err != nil {
		r.opts.Logger.Warn("Alertmanager runtime", "tenant", id, "operation", operation, "err", err)
	}
}
