package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v3"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
)

func bindRuleFederation(flags *flag.FlagSet, enabled *bool, description string) *string {
	flags.BoolVar(enabled, "rule-federation", false, description)
	return flags.String("rule-federation-grants", "", "YAML mapping rule owners to permitted source tenant IDs")
}

func loadFederationGrants(enabled bool, path string) (rulefederation.Grants, error) {
	if path == "" {
		return nil, nil
	}
	if !enabled {
		return nil, errors.New("-rule-federation-grants requires -rule-federation")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var grants rulefederation.Grants
	decoder := yaml.NewDecoder(file)
	if err := decoder.Decode(&grants); err != nil {
		return nil, err
	}
	var extra any
	switch err := decoder.Decode(&extra); {
	case err == nil:
		return nil, errors.New("rule federation grants must be a single YAML document")
	case !errors.Is(err, io.EOF):
		return nil, err
	}
	for owner, sources := range grants {
		if err := validateGrantTenant(owner); err != nil {
			return nil, fmt.Errorf("rule owner: %w", err)
		}
		for _, source := range sources {
			if err := validateGrantTenant(source); err != nil {
				return nil, fmt.Errorf("source for rule owner %q: %w", owner, err)
			}
		}
	}
	return grants, nil
}

func validateGrantTenant(tenant string) error {
	ids, err := rulefederation.Scope([]string{tenant})
	if err != nil {
		return err
	}
	if len(ids) != 1 || ids[0] != tenant {
		return fmt.Errorf("expected a single tenant ID, got %q", tenant)
	}
	return nil
}
