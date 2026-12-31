// Package v2read reads Graphite metrics and names from one native snapshot.
package v2read

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2index"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var (
	ErrNotFound = errors.New("metric not found")
	ErrRange    = errors.New("invalid render range")
	ErrTooLarge = errors.New("render range exceeds point limit")
)

type snapshot interface {
	Close() error
	PackedID(v2part.Group, string) (uint64, bool, error)
	LookupApplicationPolicy(uint64) (v2core.ApplicationPolicy, bool, error)
	VisitPolicies(context.Context, func(v2core.ApplicationPolicy) error) error
	ScanMetricArchive(context.Context, v2part.Scope, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) error
	ScanMetricRollup(context.Context, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) (int64, error)
}

// Reader owns one snapshot pin. Each request keeps it live from name
// resolution through the last archive scan. Results own their storage.
type Reader struct {
	snapshot snapshot
	index    *v2index.Snapshot
	live     func() (*v2core.Snapshot, error)
	group    v2part.Group
	shards   map[uint16][]v2part.Scope

	mu     sync.RWMutex
	closed atomic.Bool
	reads  readCounters
}

// New pins the current committed view. The caller must Close the reader
// before closing its owner.
func New(ctx context.Context, owner *v2core.Engine) (*Reader, error) {
	return newReader(ctx, owner.Snapshot)
}

// NewLive pins the fixed dictionary, parts and Find index of a serving writer.
// Each Render obtains one committed L0 snapshot for all its targets.
func NewLive(ctx context.Context, snapshots func() (*v2core.Snapshot, error)) (*Reader, error) {
	r, err := newReader(ctx, snapshots)
	if err != nil {
		return nil, err
	}
	r.live = snapshots
	return r, nil
}

func newReader(ctx context.Context, snapshots func() (*v2core.Snapshot, error)) (_ *Reader, err error) {
	pin, err := snapshots()
	if err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, pin.Close())
		}
	}()
	group, err := pin.PackedGroup()
	if err != nil {
		return nil, fmt.Errorf("policy: %w", err)
	}
	parts, err := pin.Parts()
	if err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	index, err := pin.FindIndex(ctx)
	if err != nil {
		return nil, fmt.Errorf("snapshot Find: %w", err)
	}
	r := &Reader{snapshot: pin, index: index, group: group, shards: make(map[uint16][]v2part.Scope)}
	for _, part := range parts {
		if part.Scope.Group == group {
			r.shards[part.Scope.VShard] = append(r.shards[part.Scope.VShard], part.Scope)
		}
	}
	return r, nil
}

// Close rejects new requests, waits for current reads and releases the pin.
func (r *Reader) Close() error {
	r.closed.Store(true)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.index = nil
	return r.snapshot.Close()
}

func (r *Reader) begin(ctx context.Context) error {
	r.mu.RLock()
	if r.closed.Load() {
		r.mu.RUnlock()
		return fmt.Errorf("snapshot: %w", os.ErrClosed)
	}
	if err := ctx.Err(); err != nil {
		r.mu.RUnlock()
		return fmt.Errorf("snapshot: %w", err)
	}
	return nil
}
