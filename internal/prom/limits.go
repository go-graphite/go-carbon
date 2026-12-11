package prom

import (
	"fmt"
	"strconv"

	"github.com/BurntSushi/toml"
)

const (
	FetchedSeriesLimit  = "max_fetched_series_per_query"
	FetchedChunksLimit  = "max_fetched_chunks_per_query"
	FetchedSamplesLimit = "max_samples_per_query"
)

// QueryLimits cap one backend request. A zero value disables the corresponding limit.
type QueryLimits struct {
	MaxFetchedSeries int64 `toml:"max_fetched_series_per_query"`
	MaxFetchedChunks int64 `toml:"max_fetched_chunks_per_query"`
	MaxSamples       int64 `toml:"max_samples_per_query"`
}

func (l QueryLimits) Validate() error {
	switch {
	case l.MaxFetchedSeries < 0:
		return fmt.Errorf("%s must be non-negative", FetchedSeriesLimit)
	case l.MaxFetchedChunks < 0:
		return fmt.Errorf("%s must be non-negative", FetchedChunksLimit)
	case l.MaxSamples < 0:
		return fmt.Errorf("%s must be non-negative", FetchedSamplesLimit)
	}
	return nil
}

// QueryLimitError is the v1 select protocol's HTTP 400 diagnostic.
type QueryLimitError struct {
	Reason string
	Limit  int64
}

func (e *QueryLimitError) Error() string {
	return "per-tenant limit exceeded: " + e.Reason + " (limit: " + strconv.FormatInt(e.Limit, 10) + ")"
}

// QueryLimitPolicy holds the defaults and immutable per-tenant overrides.
type QueryLimitPolicy struct {
	defaults  QueryLimits
	overrides map[string]QueryLimits
}

func LoadQueryLimitPolicy(defaults QueryLimits, path string) (QueryLimitPolicy, error) {
	if err := defaults.Validate(); err != nil {
		return QueryLimitPolicy{}, err
	}
	policy := QueryLimitPolicy{defaults: defaults}
	if path == "" {
		return policy, nil
	}
	var raw struct {
		Overrides map[string]toml.Primitive `toml:"overrides"`
	}
	meta, err := toml.DecodeFile(path, &raw)
	if err != nil {
		return QueryLimitPolicy{}, err
	}
	policy.overrides = make(map[string]QueryLimits, len(raw.Overrides))
	for tenant, entry := range raw.Overrides {
		limits := defaults
		if err := meta.PrimitiveDecode(entry, &limits); err != nil {
			return QueryLimitPolicy{}, fmt.Errorf("tenant %q: %w", tenant, err)
		}
		if err := limits.Validate(); err != nil {
			return QueryLimitPolicy{}, fmt.Errorf("tenant %q: %w", tenant, err)
		}
		policy.overrides[tenant] = limits
	}
	if unknown := meta.Undecoded(); len(unknown) != 0 {
		return QueryLimitPolicy{}, fmt.Errorf("unknown tenant limit keys: %v", unknown)
	}
	return policy, nil
}

func (p QueryLimitPolicy) ForTenant(tenant string) QueryLimits {
	if l, ok := p.overrides[tenant]; ok {
		return l
	}
	return p.defaults
}
