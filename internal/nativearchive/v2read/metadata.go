package v2read

import (
	"context"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
)

type Metric struct {
	ID     uint64
	Policy sealrollup.Config
}

func (r *Reader) resolve(name string) (Metric, error) {
	id, ok, err := r.snapshot.PackedID(r.group, name)
	if err != nil {
		return Metric{}, fmt.Errorf("snapshot %q: %w", name, err)
	}
	if !ok {
		return Metric{}, fmt.Errorf("snapshot %q: %w", name, ErrNotFound)
	}
	p, ok, err := r.snapshot.LookupApplicationPolicy(id)
	if err != nil {
		return Metric{}, fmt.Errorf("policy %q: %w", name, err)
	}
	if !ok {
		return Metric{}, fmt.Errorf("policy %q: no policy for packed ID %d", name, id)
	}
	return Metric{ID: id, Policy: p.Config()}, nil
}

// Info returns the retention ladder, aggregation and xFilesFactor from the
// same pinned policy used by Fetch.
func (r *Reader) Info(ctx context.Context, name string) (Metric, error) {
	if err := r.begin(ctx); err != nil {
		return Metric{}, err
	}
	defer r.mu.RUnlock()
	return r.resolve(name)
}

// RenderGeneration reports a cache generation for a literal owned by this
// reader. The fixed dictionary cannot acquire names from classic storage.
func (r *Reader) RenderGeneration(ctx context.Context, name string) (uint64, bool) {
	if err := r.begin(ctx); err != nil {
		return 0, false
	}
	defer r.mu.RUnlock()
	_, found, err := r.snapshot.PackedID(r.group, name)
	if err != nil || !found {
		return 0, false
	}
	if r.live == nil {
		return 0, true
	}
	generation, err := r.snapshot.(*v2core.Snapshot).LiveIntakeGeneration()
	return generation, err == nil
}

// VisitPolicies passes the admitted retention grids to quota accounting.
func (r *Reader) VisitPolicies(ctx context.Context, visit func(string, sealrollup.Config) error) error {
	if err := r.begin(ctx); err != nil {
		return err
	}
	defer r.mu.RUnlock()
	return r.snapshot.VisitPolicies(ctx, func(policy v2core.ApplicationPolicy) error {
		return visit(policy.Name, policy.Config())
	})
}
