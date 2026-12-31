package amruntime

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

type operatorConfig struct {
	Templates map[string]string `yaml:"template_files"`
	YAML      string            `yaml:"alertmanager_config"`
}

const redactedOperatorConfig = "# Alertmanager configuration redacted.\n"

func (r *Runtime) operatorConfigs(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), 8*time.Second)
	defer cancel()
	tenants, err := r.operatorTenants(ctx)
	if err != nil {
		http.Error(w, "error listing Alertmanager configurations", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/yaml")
	for _, id := range tenants {
		if ctx.Err() != nil {
			return
		}
		cfg, err := r.opts.Store.GetConfig(ctx, id)
		if errors.Is(err, alertstore.ErrNotFound) {
			continue
		}
		if err != nil {
			r.opts.Logger.Warn("Alertmanager operator configuration unavailable", "tenant", id)
			continue
		}
		raw := cfg.RawConfig
		if !safeOperatorConfig(raw) || len(cfg.Templates) != 0 {
			raw = redactedOperatorConfig
		}
		payload, err := yaml.Marshal(map[string]operatorConfig{
			id: {Templates: map[string]string{}, YAML: raw},
		})
		if err != nil {
			return
		}
		if _, err := w.Write(payload); err != nil {
			return
		}
	}
}

func (r *Runtime) operatorTenants(ctx context.Context) ([]string, error) {
	if !r.opts.AllTenants {
		return slices.Sorted(maps.Keys(r.tenantSlots())), nil
	}
	ids, err := r.operator.listTenants(ctx)
	if err != nil {
		return nil, err
	}
	ids = slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return alertstore.ValidateTenant(id) != nil })
	slices.Sort(ids)
	return slices.Compact(ids), nil
}

// Only the receiver names in a discard-only document are safe to echo. An
// allowlist keeps future integration fields, arbitrary template bodies, YAML
// comments and other text outside the operator response.
func safeOperatorConfig(raw string) bool {
	if raw == "" {
		return true
	}
	if strings.ContainsAny(raw, "#%&*!\"'|>\\") {
		return false
	}
	type namedReceiver struct {
		Name string `yaml:"name"`
	}
	var shape struct {
		Route struct {
			Receiver string `yaml:"receiver"`
		} `yaml:"route"`
		Receivers []namedReceiver `yaml:"receivers"`
	}
	d := yaml.NewDecoder(strings.NewReader(raw))
	d.KnownFields(true)
	if d.Decode(&shape) != nil || !errors.Is(d.Decode(new(any)), io.EOF) || !safeReceiverName(shape.Route.Receiver) || len(shape.Receivers) == 0 {
		return false
	}
	return !slices.ContainsFunc(shape.Receivers, func(recv namedReceiver) bool { return !safeReceiverName(recv.Name) })
}

func safeReceiverName(name string) bool {
	const allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_."
	return name != "" && strings.IndexFunc(name, func(c rune) bool {
		return !strings.ContainsRune(allowed, c)
	}) == -1
}
