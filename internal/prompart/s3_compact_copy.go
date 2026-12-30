package prompart

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
)

// CompactCatalogCopy lists the exact immutable objects to copy. The caller
// creates the objects without overwriting existing keys and then calls
// CommitCompactCatalogCopy with the same attempt.
type CompactCatalogCopy struct {
	Root    string
	Through uint64
	Objects []CompactCatalogCopyObject
}

type CompactCatalogCopyObject struct {
	Source, Destination string
}

// CompactCatalogCopyReceipt binds the source root to the independently
// verified destination pointer in the enrolled bucket and prefix.
type CompactCatalogCopyReceipt struct {
	Attempt  string
	Root     string
	ETag     string
	Through  uint64
	Observed time.Time
}

func (c CompactCatalogCopyReceipt) valid() bool {
	return validBlockUploadsPrefix(c.Attempt) && validRetentionDigest(c.Root) &&
		c.ETag != "" && len(c.ETag) <= 256 && c.Through != 0 && !c.Observed.IsZero()
}

const compactCopyHoldPrefix = "compact-copy-"

func (r *IntakeReclaimer) BeginCompactCatalogCopy(ctx context.Context, attempt string) (CompactCatalogCopy, error) {
	var copyPlan CompactCatalogCopy
	m := r.compact
	name := compactCopyHoldPrefix + attempt
	if m == nil || m.destination == nil || !validBlockUploadsPrefix(attempt) || !validBlockUploadsPrefix(name) {
		return copyPlan, ErrS3CatalogCoverage
	}
	s, prefix, seals := m.publisher.catalogReadback(), m.prefix, m.publisher.prefix
	state, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return copyPlan, err
	}
	proof := state.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding ||
		proof.Mirror != nil && proof.Mirror.Attempt == attempt {
		return copyPlan, ErrS3CatalogCoverage
	}
	current, err := s.committedCatalogMode(ctx, prefix, seals, true)
	if err != nil {
		return copyPlan, err
	}
	root, err := m.heldCopyRoot(ctx, s, state.state, name, current)
	if err != nil {
		return copyPlan, err
	}
	if root.pointer.Root == "" {
		root = current
	}
	keys := make(map[string]struct{})
	if err := s.verifyCatalogClosure(ctx, prefix, root, r.owner, keys); err != nil {
		return copyPlan, err
	}
	ordered := slices.Sorted(maps.Keys(keys))
	sourceRoot := catalogRoot + prefix + "/"
	targetRoot := catalogRoot + m.copyPrefix + "/"
	sourceShard := s3PublicationRoot + hex.EncodeToString([]byte(sourceRoot))
	targetShard := s3PublicationRoot + hex.EncodeToString([]byte(targetRoot))
	copyPlan = CompactCatalogCopy{Root: root.pointer.Root, Through: root.anchor(prefix, r.owner).Through,
		Objects: make([]CompactCatalogCopyObject, 0, len(ordered))}
	for _, key := range ordered {
		var target string
		if suffix, ok := strings.CutPrefix(key, sourceRoot); ok {
			target = targetRoot + suffix
		} else if suffix, ok := strings.CutPrefix(key, sourceShard); ok {
			target = targetShard + suffix
		} else {
			return CompactCatalogCopy{}, ErrS3CatalogCoverage
		}
		copyPlan.Objects = append(copyPlan.Objects, CompactCatalogCopyObject{Source: key, Destination: target})
	}
	if old := state.state.Holds[name]; old.Kind != "" && (old.Kind != CatalogHoldPendingCopy || !slices.Equal(old.Keys, ordered)) {
		return CompactCatalogCopy{}, ErrS3CatalogCoverage
	}
	if err := s.verifyManagedCompactRoot(ctx, prefix, state.state, current.root, true); err != nil {
		return CompactCatalogCopy{}, err
	}
	if err := s.catalogStillCurrent(ctx, prefix, current); err != nil {
		return CompactCatalogCopy{}, err
	}
	hold := catalogHold{Kind: CatalogHoldPendingCopy, Keys: ordered}
	if !hold.valid() {
		return CompactCatalogCopy{}, ErrS3CatalogCoverage
	}
	if err := s.installCatalogHold(ctx, prefix, seals, name, hold, state); err != nil {
		return CompactCatalogCopy{}, err
	}
	return copyPlan, nil
}

func (m *compactProofReclaimer) heldCopyRoot(ctx context.Context, s *s3ReadSource, state managedCatalogState, name string,
	current committedCatalog,
) (committedCatalog, error) {
	var result committedCatalog
	h := state.Holds[name]
	if h.Kind == "" {
		return result, nil
	}
	if h.Kind != CatalogHoldPendingCopy {
		return result, ErrS3CatalogCoverage
	}
	for _, key := range h.Keys {
		id, ok := strings.CutPrefix(key, catalogRoot+m.prefix+"/root/")
		if !ok {
			continue
		}
		if result.pointer.Root != "" {
			return committedCatalog{}, ErrS3CatalogCoverage
		}
		root, err := s.readCatalogRoot(ctx, m.prefix, id)
		if err != nil {
			return result, err
		}
		result = committedCatalog{pointer: catalogPointer{Root: id, Floors: root.floors()}, root: root}
	}
	if result.pointer.Root == "" || !current.root.follows(result.root) {
		return committedCatalog{}, ErrS3CatalogCoverage
	}
	return result, nil
}

// CommitCompactCatalogCopy verifies the uploaded immutable payload in the
// destination bucket, advances its pointer under the destination fence, then
// records the primary receipt and releases the hold in one registry CAS.
func (r *IntakeReclaimer) CommitCompactCatalogCopy(ctx context.Context, attempt string) (CompactCatalogCopyReceipt, error) {
	var result CompactCatalogCopyReceipt
	m := r.compact
	name := compactCopyHoldPrefix + attempt
	if m == nil || m.destination == nil || !validBlockUploadsPrefix(attempt) || !validBlockUploadsPrefix(name) {
		return result, ErrS3CatalogCoverage
	}
	s, d, seals := m.publisher.catalogReadback(), m.destination, m.publisher.prefix
	primary, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return result, err
	}
	proof := primary.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding {
		return result, ErrS3CatalogCoverage
	}
	current, err := s.committedCatalogMode(ctx, m.prefix, seals, true)
	if err != nil {
		return result, err
	}
	if err := s.verifyManagedCompactRoot(ctx, m.prefix, primary.state, current.root, true); err != nil {
		return result, err
	}
	previous, remote, err := m.verifyDestination(ctx, seals, r.owner)
	if err != nil {
		return result, err
	}
	if proof.Mirror != nil && proof.Mirror.Attempt == attempt {
		if proof.Mirror.matches(previous, remote) {
			return *proof.Mirror, nil
		}
		return result, ErrS3CatalogCoverage
	}
	held, err := m.heldCopyRoot(ctx, s, primary.state, name, current)
	if err != nil || held.pointer.Root == "" {
		return result, errors.Join(err, ErrS3CatalogCoverage)
	}
	root, err := d.readCatalogRoot(ctx, m.copyPrefix, held.pointer.Root)
	if err != nil {
		return result, err
	}
	if !root.follows(previous.root) ||
		proof.Mirror != nil && (remote.now.Before(proof.Mirror.Observed) || root.Owners[0].LooseAfter < proof.Mirror.Through) {
		return result, ErrS3CatalogCoverage
	}
	copied := committedCatalog{root: root, pointer: catalogPointer{Root: held.pointer.Root, Floors: root.floors()}}
	if err := d.verifyCatalogClosure(ctx, m.copyPrefix, copied, r.owner, nil); err != nil {
		return result, err
	}
	err = d.withCatalogFence(ctx, m.copyPrefix, seals, remote, func(call context.Context, destination *catalogFence) error {
		return s.withCatalogFence(call, m.prefix, seals, primary, func(call context.Context, source *catalogFence) error {
			if err := s.catalogStillCurrent(call, m.prefix, current); err != nil {
				return err
			}
			if err := d.catalogStillCurrent(call, m.copyPrefix, previous); err != nil {
				return err
			}
			return r.fenced(call, proof.Base, func(call context.Context) error {
				if previous.pointer.Root != copied.pointer.Root {
					raw, err := json.Marshal(copied.pointer)
					if err != nil {
						return err
					}
					writer := S3BlockPublisher{source: d, slots: make(chan struct{}, 1)}
					if err := writer.advanceCatalog(call, m.copyPrefix, previous.etag, raw, nil); err != nil {
						return err
					}
				}
				actual, err := d.committedCatalogMode(call, m.copyPrefix, seals, true)
				if err != nil || actual.pointer.Root != copied.pointer.Root || actual.etag == "" {
					return errors.Join(ErrS3CatalogCoverage, err)
				}
				if err := destination.advanceFloor(call, actual.pointer); err != nil {
					return err
				}
				result = CompactCatalogCopyReceipt{Attempt: attempt, Root: actual.pointer.Root, ETag: actual.etag,
					Through: actual.anchor(m.copyPrefix, r.owner).Through, Observed: remote.now}
				state := source.state
				next := *state.Compact
				next.Mirror = &result
				state.Compact = &next
				state.Holds = maps.Clone(state.Holds)
				delete(state.Holds, name)
				return source.update(call, state)
			})
		})
	})
	if err != nil {
		return CompactCatalogCopyReceipt{}, err
	}
	return result, nil
}

func (c CompactCatalogCopyReceipt) matches(root committedCatalog, receipt catalogStateReceipt) bool {
	return c.Root == root.pointer.Root && c.ETag == root.etag && !receipt.now.Before(c.Observed) &&
		len(root.root.Owners) == 1 && c.Through == root.root.Owners[0].LooseAfter
}
