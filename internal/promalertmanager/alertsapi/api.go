// Package alertsapi provides the Mimir 3.0.1 tenant configuration endpoint
// and a read-only inspector for its stored checkpoints.
package alertsapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/gorilla/mux"
	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const ConfigPath = "/api/v1/alerts"

// ConfigStore is the portion of the bucket store used by the configuration API.
type ConfigStore interface {
	GetConfig(context.Context, string) (alertstore.Config, error)
	PutConfig(context.Context, alertstore.Config) error
	DeleteConfig(context.Context, string) error
}

type Limits struct {
	ConfigBytes   int
	TemplateCount int
	TemplateBytes int
}

const TenantHeader = "X-Scope-OrgID"

type configAPI struct {
	store     ConfigStore
	limits    Limits
	mutations sync.Mutex
}

// New serves tenant config CRUD for a trusted loopback listener or gateway.
func New(store ConfigStore, limits Limits) http.Handler {
	api := &configAPI{store: store, limits: limits}
	router := mux.NewRouter()
	router.Handle(ConfigPath, configCompression(WithTenant(api.get))).Methods(http.MethodGet)
	router.Handle(ConfigPath, configCompression(WithTenant(api.put))).Methods(http.MethodPost)
	router.Handle(ConfigPath, configCompression(WithTenant(api.delete))).Methods(http.MethodDelete)
	return router
}

// WithTenant extracts and validates the single tenant used by Alertmanager.
func WithTenant(next func(http.ResponseWriter, *http.Request, string)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw := r.Header.Get(TenantHeader)
		if raw == "" {
			http.Error(w, "no org id", http.StatusUnauthorized)
			return
		}
		ids := strings.Split(raw, "|")
		for _, id := range ids {
			if id == "" {
				continue
			}
			if err := alertstore.ValidateTenant(id); err != nil {
				http.Error(w, err.Error(), http.StatusUnauthorized)
				return
			}
		}
		slices.Sort(ids)
		ids = slices.Compact(ids)
		if len(ids) != 1 {
			http.Error(w, fmt.Sprintf("too many tenant IDs present in the request. max: 1 actual: %d", len(ids)), http.StatusUnprocessableEntity)
			return
		}
		if ids[0] == "" {
			http.Error(w, "no org id", http.StatusUnauthorized)
			return
		}
		next(w, r, ids[0])
	})
}

type configDocument struct {
	Files map[string]string `yaml:"template_files"`
	YAML  string            `yaml:"alertmanager_config"`
}

func (a *configAPI) get(w http.ResponseWriter, r *http.Request, id string) {
	config, err := a.store.GetConfig(r.Context(), id)
	switch {
	case errors.Is(err, alertstore.ErrNotFound):
		http.Error(w, alertstore.ErrNotFound.Error(), http.StatusNotFound)
		return
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	document := configDocument{YAML: config.RawConfig, Files: make(map[string]string, len(config.Templates))}
	for _, file := range config.Templates {
		document.Files[file.Name] = file.Body
	}
	payload, err := yaml.Marshal(document)
	if err != nil {
		http.Error(w, "error marshalling YAML Alertmanager config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(payload)
}

func (a *configAPI) put(w http.ResponseWriter, r *http.Request, id string) {
	limits := a.limits
	var reader io.Reader = r.Body
	if limits.ConfigBytes > 0 && limits.ConfigBytes < math.MaxInt {
		reader = io.LimitReader(reader, int64(limits.ConfigBytes)+1)
	}
	payload, err := io.ReadAll(reader)
	if err != nil {
		http.Error(w, "unable to read the Alertmanager config: "+err.Error(), http.StatusBadRequest)
		return
	}
	if limits.ConfigBytes > 0 && len(payload) > limits.ConfigBytes {
		http.Error(w, fmt.Sprintf("Alertmanager configuration is too big, limit: %d bytes", limits.ConfigBytes), http.StatusBadRequest)
		return
	}
	var document configDocument
	if err := yaml.Unmarshal(payload, &document); err != nil {
		http.Error(w, "error marshalling YAML Alertmanager config: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := validateDocument(document, limits, id); err != nil {
		http.Error(w, "error validating Alertmanager config: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Hold the write lock across the read and replace so extension fields
	// belong to the same object version that the request updates.
	a.mutations.Lock()
	defer a.mutations.Unlock()
	current, err := a.store.GetConfig(r.Context(), id)
	var invalid *alertstore.ConfigDecodeError
	if err != nil && !errors.Is(err, alertstore.ErrNotFound) && !errors.As(err, &invalid) {
		http.Error(w, "unable to store the Alertmanager config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	current.Tenant = id
	current.RawConfig = document.YAML
	current.ReplaceTemplates(document.Files)
	if err := a.store.PutConfig(r.Context(), current); err != nil {
		http.Error(w, "unable to store the Alertmanager config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func (a *configAPI) delete(w http.ResponseWriter, r *http.Request, id string) {
	a.mutations.Lock()
	defer a.mutations.Unlock()
	if err := a.store.DeleteConfig(r.Context(), id); err != nil {
		http.Error(w, "unable to delete the Alertmanager config: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}
