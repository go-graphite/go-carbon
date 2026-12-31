package main

import (
	"fmt"
	"os"
	"time"

	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

type tenantLimits struct {
	MaxGroups           *int                   `yaml:"max_groups"`
	MaxRules            *int                   `yaml:"max_rules"`
	MinInterval         model.Duration         `yaml:"min_interval"`
	Validation          model.ValidationScheme `yaml:"name_validation"`
	ProtectedNamespaces []string               `yaml:"protected_namespaces"`
	Namespaces          map[string]groupLimits `yaml:"namespaces"`
}

type groupLimits struct {
	MaxGroups *int `yaml:"max_groups"`
	MaxRules  *int `yaml:"max_rules"`
}

func loadLimits(path string) (func(string, string) rulesapi.Limits, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	tenants := make(map[string]tenantLimits)
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	if err := decoder.Decode(&tenants); err != nil {
		return nil, err
	}

	type policy struct {
		limits     rulesapi.Limits
		namespaces map[string]rulesapi.Limits
	}
	policies := make(map[string]policy, len(tenants))
	for tenant, cfg := range tenants {
		if err := rulestore.ValidateTenant(tenant); err != nil {
			return nil, err
		}
		if tenant == "" {
			return nil, fmt.Errorf("tenant name must be nonempty")
		}

		limits := rulesapi.DefaultLimits()
		applyGroupLimits(&limits, groupLimits{MaxGroups: cfg.MaxGroups, MaxRules: cfg.MaxRules})
		limits.MinInterval = time.Duration(cfg.MinInterval)
		limits.Validation = cfg.Validation
		namespaces := make(map[string]rulesapi.Limits)
		for namespace, override := range cfg.Namespaces {
			local := limits
			applyGroupLimits(&local, override)
			namespaces[namespace] = local
		}
		for _, namespace := range cfg.ProtectedNamespaces {
			local, ok := namespaces[namespace]
			if !ok {
				local = limits
			}
			local.Protected = true
			namespaces[namespace] = local
		}
		policies[tenant] = policy{limits: limits, namespaces: namespaces}
	}
	return func(tenant, namespace string) rulesapi.Limits {
		p, ok := policies[tenant]
		if !ok {
			return rulesapi.DefaultLimits()
		}
		if override, ok := p.namespaces[namespace]; ok {
			return override
		}
		return p.limits
	}, nil
}

func applyGroupLimits(limits *rulesapi.Limits, override groupLimits) {
	if override.MaxGroups != nil {
		limits.MaxGroups = *override.MaxGroups
	}
	if override.MaxRules != nil {
		limits.MaxRules = *override.MaxRules
	}
}
