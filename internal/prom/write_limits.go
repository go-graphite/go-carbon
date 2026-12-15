package prom

import (
	"fmt"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/prometheus/common/model"
)

type WriteLimits struct {
	BlockRetention       model.Duration `toml:"compactor_blocks_retention_period,omitempty"`
	IngestionRate        *float64       `toml:"ingestion_rate,omitempty"`
	IngestionBurstSize   *int           `toml:"ingestion_burst_size,omitempty"`
	MaxSeriesPerUser     int            `toml:"max_global_series_per_user,omitempty"`
	MaxSeriesPerMetric   int            `toml:"max_global_series_per_metric,omitempty"`
	MaxMetadataPerUser   int            `toml:"max_global_metadata_per_user,omitempty"`
	MaxMetadataPerMetric int            `toml:"max_global_metadata_per_metric,omitempty"`
	MaxMetadataLength    *int           `toml:"max_metadata_length,omitempty"`
	MaxLabelNames        int            `toml:"max_label_names_per_series,omitempty"`
	MaxInfoLabelNames    int            `toml:"max_label_names_per_info_series,omitempty"`
	MaxLabelNameLength   int            `toml:"max_label_name_length,omitempty"`
	MaxLabelValueLength  int            `toml:"max_label_value_length,omitempty"`
}

func (l WriteLimits) Validate() error {
	if l.BlockRetention < 0 {
		return fmt.Errorf("compactor_blocks_retention_period must be non-negative")
	}
	if l.IngestionRate != nil && (math.IsNaN(*l.IngestionRate) || math.IsInf(*l.IngestionRate, 0) || *l.IngestionRate < 0) ||
		l.IngestionBurstSize != nil && *l.IngestionBurstSize < 0 || l.MaxSeriesPerUser < 0 || l.MaxSeriesPerMetric < 0 ||
		l.MaxMetadataPerUser < 0 || l.MaxMetadataPerMetric < 0 ||
		l.MaxMetadataLength != nil && *l.MaxMetadataLength < 0 ||
		l.MaxLabelNames < 0 || l.MaxInfoLabelNames < 0 || l.MaxLabelNameLength < 0 || l.MaxLabelValueLength < 0 {
		return fmt.Errorf("Prometheus write limits must be finite and non-negative")
	}
	return nil
}

func (l *WriteLimits) RateLimited() bool {
	return l != nil && (l.IngestionRate != nil || l.IngestionBurstSize != nil)
}

func (l *WriteLimits) SeriesLimited() bool {
	return l != nil && (l.MaxSeriesPerUser > 0 || l.MaxSeriesPerMetric > 0)
}

type WriteLimitPolicy struct {
	mu       sync.Mutex
	defaults WriteLimits
	path     string
	current  atomic.Pointer[WriteLimitSnapshot]
}

// A nil snapshot or tenant entry means the request has no configured limits.
type WriteLimitSnapshot struct {
	defaults  *WriteLimits
	overrides map[string]*WriteLimits
}

func NewWriteLimitPolicy(defaults WriteLimits, path string) (*WriteLimitPolicy, error) {
	p := &WriteLimitPolicy{}
	if err := p.Configure(defaults, path); err != nil {
		return nil, err
	}
	return p, nil
}

// Configure publishes defaults and overrides together if both are valid.
func (p *WriteLimitPolicy) Configure(defaults WriteLimits, path string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.configure(defaults, path)
}

func (p *WriteLimitPolicy) Reload() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.path == "" {
		return nil
	}
	return p.configure(p.defaults, p.path)
}

// Reloads reports whether Reload can publish a different policy.
func (p *WriteLimitPolicy) Reloads() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.path != ""
}

func configuredWriteLimits(limits WriteLimits) *WriteLimits {
	if limits == (WriteLimits{}) {
		return nil
	}
	return &limits
}

func (p *WriteLimitPolicy) configure(defaults WriteLimits, path string) error {
	if err := defaults.Validate(); err != nil {
		return err
	}
	var next *WriteLimitSnapshot
	if defaults != (WriteLimits{}) || path != "" {
		next = &WriteLimitSnapshot{defaults: configuredWriteLimits(defaults)}
	}
	if path != "" {
		var raw struct {
			Overrides map[string]toml.Primitive `toml:"overrides"`
		}
		meta, err := toml.DecodeFile(path, &raw)
		if err != nil {
			return err
		}
		next.overrides = make(map[string]*WriteLimits, len(raw.Overrides))
		for tenant, entry := range raw.Overrides {
			limits := defaults
			if limits.IngestionRate != nil {
				rate := *limits.IngestionRate
				limits.IngestionRate = &rate
			}
			if limits.IngestionBurstSize != nil {
				burst := *limits.IngestionBurstSize
				limits.IngestionBurstSize = &burst
			}
			if limits.MaxMetadataLength != nil {
				length := *limits.MaxMetadataLength
				limits.MaxMetadataLength = &length
			}
			if err := meta.PrimitiveDecode(entry, &limits); err != nil {
				return fmt.Errorf("tenant %q: %w", tenant, err)
			}
			if err := limits.Validate(); err != nil {
				return fmt.Errorf("tenant %q: %w", tenant, err)
			}
			if resolved := configuredWriteLimits(limits); resolved != nil || next.defaults != nil {
				next.overrides[tenant] = resolved
			}
		}
		if unknown := meta.Undecoded(); len(unknown) != 0 {
			return fmt.Errorf("unknown tenant write limits: %v", unknown)
		}
		if len(next.overrides) == 0 && next.defaults == nil {
			next = nil
		}
	}
	p.defaults, p.path = defaults, path
	if !reflect.DeepEqual(p.current.Load(), next) {
		p.current.Store(next)
	}
	return nil
}

func (p *WriteLimitPolicy) Snapshot() *WriteLimitSnapshot {
	if p == nil {
		return nil
	}
	return p.current.Load()
}

func (s *WriteLimitSnapshot) ForTenant(tenant string) *WriteLimits {
	if s == nil {
		return nil
	}
	if len(s.overrides) != 0 {
		if limits, ok := s.overrides[tenant]; ok {
			return limits
		}
	}
	return s.defaults
}

// BlockRetention returns a tenant lookup pinned to one validated policy.
// A nil lookup means every tenant keeps its blocks indefinitely.
func (p *WriteLimitPolicy) BlockRetention() func(string) time.Duration {
	snapshot := p.Snapshot()
	if snapshot == nil {
		return nil
	}
	if snapshot.defaults == nil || snapshot.defaults.BlockRetention == 0 {
		enabled := false
		for _, limits := range snapshot.overrides {
			if limits != nil && limits.BlockRetention != 0 {
				enabled = true
				break
			}
		}
		if !enabled {
			return nil
		}
	}
	return func(tenant string) time.Duration {
		if limits := snapshot.ForTenant(tenant); limits != nil {
			return time.Duration(limits.BlockRetention)
		}
		return 0
	}
}
