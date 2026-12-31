// Package rulesapi serves the Mimir 3.0.1 ruler configuration routes.
package rulesapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

const (
	Path             = "/prometheus/config/v1/rules"
	TenantHeader     = "X-Scope-OrgID"
	ProtectionHeader = "X-Mimir-Ruler-Protected-Namespaces"
	OverrideHeader   = "X-Mimir-Ruler-Override-Namespace-Protection"
)

// Limits describes the effective configuration for a tenant and namespace.
// A nonpositive limit disables the corresponding check.
type Limits struct {
	MaxGroups   int
	MaxRules    int
	MinInterval time.Duration
	Validation  model.ValidationScheme
	Protected   bool
}

// DefaultLimits returns the default rule group quotas.
func DefaultLimits() Limits { return Limits{MaxGroups: 70, MaxRules: 20} }

type Options struct {
	// Tenant resolves the authenticated tenant. The default uses X-Scope-OrgID
	// and must be placed behind a gateway that authenticates and sets it.
	Tenant func(*http.Request) string
	// Limits can supply per-tenant and per-namespace runtime overrides.
	// The default applies Mimir's limits of 70 groups and 20 rules per group.
	Limits func(tenant, namespace string) Limits
	// RuleFederation allows groups to set source_tenants.
	RuleFederation   bool
	FederationGrants rulefederation.Grants
	// RequestFederation controls the federation middleware. Config operations
	// still require exactly one tenant after normalization.
	RequestFederation bool
	MaxRequestTenants int
}

type handler struct {
	store rulestore.Store
	opts  Options
	// Serialize list/count/write and namespace deletion within this handler.
	// Multi-instance writers require an externally fenced ownership boundary.
	mutations sync.Mutex
}

// New mounts the configuration routes at their normal Mimir paths.
func New(store rulestore.Store, opts Options) http.Handler {
	if opts.Tenant == nil {
		opts.Tenant = func(r *http.Request) string { return r.Header.Get(TenantHeader) }
	}
	if opts.Limits == nil {
		opts.Limits = func(_, _ string) Limits { return DefaultLimits() }
	}
	api := &handler{store: store, opts: opts}
	router := mux.NewRouter().UseEncodedPath()
	namespace := Path + "/{namespace}"
	group := namespace + "/{group}"
	router.Handle(Path, compressed(api.serve(api.list))).Methods(http.MethodGet)
	router.Handle(namespace, compressed(api.serve(api.list))).Methods(http.MethodGet)
	router.Handle(group, compressed(api.serve(api.get))).Methods(http.MethodGet)
	router.Handle(namespace, compressed(api.serve(api.put))).Methods(http.MethodPost)
	router.Handle(namespace, compressed(api.serve(api.remove))).Methods(http.MethodDelete)
	router.Handle(group, compressed(api.serve(api.remove))).Methods(http.MethodDelete)
	return router
}

func (h *handler) serve(action func(http.ResponseWriter, *http.Request, rulestore.Key)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rawTenant := h.opts.Tenant(r)
		if rawTenant == "" {
			http.Error(w, "no org id", http.StatusUnauthorized)
			return
		}
		tenants := strings.Split(rawTenant, "|")
		for _, tenant := range tenants {
			if err := rulestore.ValidateTenant(tenant); err != nil {
				http.Error(w, err.Error(), http.StatusUnauthorized)
				return
			}
		}
		slices.Sort(tenants)
		tenants = slices.Compact(tenants)
		maxTenants := h.opts.MaxRequestTenants
		if !h.opts.RequestFederation {
			maxTenants = 1
		}
		if maxTenants > 0 && len(tenants) > maxTenants {
			http.Error(w, fmt.Sprintf("too many tenant IDs present in the request. max: %d actual: %d", maxTenants, len(tenants)), http.StatusUnprocessableEntity)
			return
		}
		if len(tenants) != 1 || tenants[0] == "" {
			writeError(w, http.StatusBadRequest, "bad_data", "no valid org id found")
			return
		}
		key, err := routeKey(tenants[0], mux.Vars(r))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "server_error", err.Error())
			return
		}
		action(w, r, key)
	}
}

func (h *handler) list(w http.ResponseWriter, r *http.Request, key rulestore.Key) {
	groups, err := h.store.List(r.Context(), key.Tenant, key.Namespace)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	formatted := make(map[string][]yamlGroup)
	var protected []string
	for _, group := range groups {
		if _, seen := formatted[group.Namespace]; !seen && h.opts.Limits(key.Tenant, group.Namespace).Protected {
			protected = append(protected, group.Namespace)
		}
		formatted[group.Namespace] = append(formatted[group.Namespace], toYAML(group))
	}
	slices.Sort(protected)
	writeYAML(w, formatted, strings.Join(protected, ","))
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, key rulestore.Key) {
	group, err := h.store.Get(r.Context(), key)
	switch {
	case errors.Is(err, rulestore.ErrGroupNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case err != nil:
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		var protected string
		if h.opts.Limits(key.Tenant, key.Namespace).Protected {
			protected = key.Namespace
		}
		writeYAML(w, toYAML(group), protected)
	}
}

func (h *handler) put(w http.ResponseWriter, r *http.Request, key rulestore.Key) {
	limits := h.opts.Limits(key.Tenant, key.Namespace)
	if modificationForbidden(w, r, key.Namespace, limits.Protected) {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	group, err := parseGroup(body, h.opts.RuleFederation, limits.Validation)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if len(group.SourceTenants) > 0 {
		sources, err := rulefederation.Scope(group.SourceTenants)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !h.opts.FederationGrants.Allows(key.Tenant, sources) {
			http.Error(w, rulefederation.Denied, http.StatusForbidden)
			return
		}
	}
	if limits.MaxRules > 0 && len(group.Rules) > limits.MaxRules {
		http.Error(w, fmt.Sprintf("per-user rules per rule group limit (limit: %d actual: %d) exceeded", limits.MaxRules, len(group.Rules)), http.StatusBadRequest)
		return
	}
	if limits.MinInterval > 0 && group.Interval != 0 && group.Interval < limits.MinInterval {
		http.Error(w, fmt.Sprintf("per-user minimum rule evaluation interval limit (limit: %s actual: %s) exceeded", model.Duration(limits.MinInterval), model.Duration(group.Interval)), http.StatusBadRequest)
		return
	}

	h.mutations.Lock()
	defer h.mutations.Unlock()
	ctx := r.Context()
	if limits.MaxGroups > 0 {
		keys, err := h.store.ListKeys(ctx, key.Tenant, "")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		// 3.0.1 charges the incoming group even when replacing an existing
		// key and applies the namespace's effective limit to the tenant count.
		if count := len(keys) + 1; count > limits.MaxGroups {
			http.Error(w, fmt.Sprintf("per-user rule groups limit (limit: %d actual: %d) exceeded", limits.MaxGroups, count), http.StatusBadRequest)
			return
		}
	}
	key.Group = group.Name
	// This is an upsert. Reading the old object is only needed to retain
	// extensions when the object can be decoded.
	if previous, err := h.store.Get(ctx, key); err == nil {
		group.PreserveExtensions(previous)
	}
	if err := h.store.Put(ctx, key, group); err != nil {
		if errors.Is(err, rulestore.ErrMutationRateLimited) {
			writeError(w, http.StatusTooManyRequests, "server_error", "per-rule group rate limit exceeded")
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeAccepted(w)
}

func (h *handler) remove(w http.ResponseWriter, r *http.Request, key rulestore.Key) {
	if modificationForbidden(w, r, key.Namespace, h.opts.Limits(key.Tenant, key.Namespace).Protected) {
		return
	}
	h.mutations.Lock()
	defer h.mutations.Unlock()
	var err error
	if key.Group == "" {
		err = h.store.DeleteNamespace(r.Context(), key.Tenant, key.Namespace)
	} else {
		err = h.store.Delete(r.Context(), key)
	}
	switch {
	case errors.Is(err, rulestore.ErrGroupNotFound), errors.Is(err, rulestore.ErrNamespaceNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case err != nil:
		writeError(w, http.StatusInternalServerError, "server_error", err.Error())
	default:
		writeAccepted(w)
	}
}

func modificationForbidden(w http.ResponseWriter, r *http.Request, namespace string, protected bool) bool {
	override := strings.Split(r.Header.Get(OverrideHeader), ",")
	if protected && !slices.Contains(override, namespace) {
		http.Error(w, "namespace is protected, no modification allowed", http.StatusForbidden)
		return true
	}
	return false
}

func writeYAML(w http.ResponseWriter, doc any, protected string) {
	data, err := yaml.Marshal(doc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	if protected != "" {
		w.Header().Set(ProtectionHeader, protected)
	}
	_, _ = w.Write(data)
}

type envelope struct {
	Status    string `json:"status"`
	Data      any    `json:"data"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

func writeAccepted(w http.ResponseWriter) {
	data, _ := json.Marshal(envelope{Status: "success"})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, code int, kind, message string) {
	data, _ := json.Marshal(envelope{Status: "error", ErrorType: kind, Error: message})
	w.WriteHeader(code)
	_, _ = w.Write(data)
}
