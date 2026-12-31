// Package rulefederation defines the source scope shared by configuration
// admission and the evaluator.
package rulefederation

import (
	"errors"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

// Scope normalizes source tenants the way the query frontend interprets an
// X-Scope-OrgID header. Validation and authorization use this same scope.
func Scope(configured []string) ([]string, error) {
	if len(configured) == 0 {
		return nil, nil
	}
	ids := strings.Split(strings.Join(configured, "|"), "|")
	for _, id := range ids {
		if id == "" {
			return nil, errors.New("no org id")
		}
		if err := rulestore.ValidateTenant(id); err != nil {
			return nil, err
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids), nil
}

// Grants lists the sources each rule owner can read. A missing owner or source
// denies access. Configure grants before starting a handler or evaluator.
type Grants map[string][]string

func (g Grants) Allows(owner string, sources []string) bool {
	for _, source := range sources {
		if !slices.Contains(g[owner], source) {
			return false
		}
	}
	return len(sources) > 0
}

const Denied = "rule owner is not authorized to query all source tenants"
