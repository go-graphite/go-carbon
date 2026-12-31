package v2read

import (
	"context"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2index"
)

// Find holds the reader pin through discovery. The callback must complete
// before closing the reader.
func (r *Reader) Find(ctx context.Context, visit func(*v2index.Snapshot) error) error {
	if err := r.begin(ctx); err != nil {
		return err
	}
	defer r.mu.RUnlock()
	return visit(r.index)
}
