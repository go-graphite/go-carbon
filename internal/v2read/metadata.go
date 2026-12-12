package v2read

import (
	"context"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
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
