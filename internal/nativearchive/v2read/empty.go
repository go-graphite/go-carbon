package v2read

import (
	"context"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2index"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// NewEmpty supplies the ordinary missing-metric responses for a detached
// native archive without opening an uncommitted or partially removed catalog.
func NewEmpty() *Reader {
	return &Reader{snapshot: emptyArchive{}, index: &v2index.Snapshot{}}
}

type emptyArchive struct{}

func (emptyArchive) Close() error { return nil }

func (emptyArchive) PackedID(v2part.Group, string) (uint64, bool, error) {
	return 0, false, nil
}

func (emptyArchive) LookupApplicationPolicy(uint64) (v2core.ApplicationPolicy, bool, error) {
	return v2core.ApplicationPolicy{}, false, nil
}

func (emptyArchive) VisitPolicies(ctx context.Context, _ func(v2core.ApplicationPolicy) error) error {
	return ctx.Err()
}

func (emptyArchive) ScanMetricArchive(context.Context, v2part.Scope, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) error {
	return ErrNotFound
}

func (emptyArchive) ScanMetricRollup(context.Context, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) (int64, error) {
	return 0, ErrNotFound
}
