package v2core

import (
	"cmp"
	"context"
	"errors"
	"os"
	"slices"
	"sync"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// PartInfo describes a verified file in the pinned catalog. Header.Records
// counts physical SST rows before dense-slot expansion.
type PartInfo struct {
	Name       string
	Encoding   string
	Source     v2part.Provenance
	Descriptor v2part.Digest
	v2part.Header
}

// Snapshot keeps the opened inventory and part descriptors live through owner
// close. Close must be called after all reads. Row visitors must return before
// closing the snapshot or owner.
type Snapshot struct {
	mu    sync.RWMutex
	owner *Engine
	view  *ownerView
}

func (s *Snapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owner != nil {
		e := s.owner
		if e.maintenance {
			e.mu.Lock()
			e.snapshots[s.view]--
			if e.snapshots[s.view] == 0 {
				delete(e.snapshots, s.view)
			}
			e.mu.Unlock()
		}
		e.readers.Done()
		s.owner, s.view = nil, nil
	}
	return nil
}

func (s *Snapshot) Parts() ([]PartInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return nil, os.ErrClosed
	}
	out := make([]PartInfo, len(s.view.parts))
	for i, p := range s.view.parts {
		out[i] = p.info
	}
	return out, nil
}

// Lookup resolves an exact scoped part identity in the pinned catalog.
func (s *Snapshot) Lookup(scope v2part.Scope) (PartInfo, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return PartInfo{}, false, os.ErrClosed
	}
	i, ok := s.view.byScope[scope]
	if !ok {
		return PartInfo{}, false, nil
	}
	return s.view.parts[i].info, true, nil
}

// LookupName resolves a converter dictionary binding admitted at bootstrap.
func (s *Snapshot) LookupName(group v2part.Group, shard uint16, id uint32) (string, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return "", false, os.ErrClosed
	}
	if c := s.view.packed; c != nil {
		p, ok := c.byID[packID(shard, id)]
		if group != c.header.Group || !ok {
			return "", false, nil
		}
		return p.Name, true, nil
	}
	name, ok := s.view.names[nameID{Group: group, Shard: shard, ID: id}]
	return name, ok, nil
}

// PackedID resolves a name in an owner created with the packed key policy.
func (s *Snapshot) PackedID(group v2part.Group, name string) (uint64, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return 0, false, os.ErrClosed
	}
	c := s.view.packed
	if c == nil || group != c.header.Group {
		return 0, false, nil
	}
	id, ok := c.byName[name]
	return id, ok, nil
}

// LookupApplicationPolicy resolves the exact policy bound to a packed ID.
func (s *Snapshot) LookupApplicationPolicy(id uint64) (ApplicationPolicy, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return ApplicationPolicy{}, false, os.ErrClosed
	}
	if s.view.packed == nil {
		return ApplicationPolicy{}, false, nil
	}
	p, ok := s.view.packed.byID[id]
	return p, ok, nil
}

// L0 reports the committed pending segment inventory.
func (s *Snapshot) L0() (L0Stats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return L0Stats{}, os.ErrClosed
	}
	return s.view.l0Stats, nil
}

// Scan visits the merged logical rows of a committed scope in part key order.
// Values and keys are borrowed for the duration of a visitor call.
func (s *Snapshot) Scan(ctx context.Context, scope v2part.Scope, visit func(v2part.Row) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return os.ErrClosed
	}
	i, ok := s.view.byScope[scope]
	if !ok {
		return os.ErrNotExist
	}
	if visit == nil {
		return errors.New("part scan requires a row visitor")
	}
	if s.view.packed != nil {
		visit = s.view.packed.namedRows(visit)
	}
	pending, err := s.view.pendingScopeRows(ctx, scope)
	if err != nil {
		return err
	}
	return mergeArchive(ctx, s.view.parts[i].pin, pending, func(row v2part.ArchiveRow) error {
		return visit(row.Row)
	})
}

// Save creates an independently reopenable owner from the pinned snapshot.
// SSTs, descriptors, admitted IDs and the committed L0 segments are preserved.
func (s *Snapshot) Save(ctx context.Context, dest string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return os.ErrClosed
	}
	dest, err := ownerDestination(dest)
	if err != nil {
		return err
	}
	if containsPath(s.owner.path, dest) || containsPath(dest, s.owner.path) {
		return errors.New("snapshot and source owner must be disjoint")
	}
	names := make([]nameBinding, 0, len(s.view.names))
	for id, name := range s.view.names {
		names = append(names, nameBinding{nameID: id, Name: name})
	}
	slices.SortFunc(names, func(a, b nameBinding) int {
		if c := cmp.Compare(a.Group, b.Group); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Shard, b.Shard); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return publish(ctx, dest, s.view.parts, names, s.view.packed, s.view, s.owner.root, nil)
}
