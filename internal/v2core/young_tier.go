package v2core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type youngPartBudget struct {
	limit uint64
	bytes atomic.Uint64
	peak  atomic.Uint64
}

func (b *youngPartBudget) reserve(n uint64) bool {
	for used := b.bytes.Load(); n <= b.limit-used; used = b.bytes.Load() {
		if b.bytes.CompareAndSwap(used, used+n) {
			for peak := b.peak.Load(); peak < used+n && !b.peak.CompareAndSwap(peak, used+n); peak = b.peak.Load() {
			}
			return true
		}
	}
	return false
}

type sealCoverage struct {
	files   []string
	through uint64 // zero when the head includes replayed applications
	young   bool
}

type youngSeal struct {
	parts         []*packedYoungPart
	next          coreFrontier
	files         []string
	created       time.Time
	points, names uint64
	budget        *youngPartBudget
	charge        uint64
	refs          atomic.Int64
}

// Every generation pins complete seals, the same unit installed durably.
func (s *youngSeal) retain() { s.refs.Add(1) }

func (s *youngSeal) release() {
	if s.refs.Add(-1) == 0 {
		for _, p := range s.parts {
			p.slab, p.checkpoints = nil, nil
		}
		s.budget.bytes.Add(0 - s.charge)
	}
}

func (g *sealedPartGC) youngSeals() []*youngSeal {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inventory.young
}

// The seal owns fileMu. Drain earlier coverage before using the classic writer,
// so a synced classic frontier never jumps over an undurable seal.
func (o *coreOwner) tryPublishYoung(plan coreSealPlan, points int, next coreFrontier, coverage *sealCoverage) (bool, error) {
	seal := &youngSeal{next: next, created: time.Now(), points: uint64(points), names: uint64(plan.Names), budget: o.youngBudget}
	o.gc.mu.Lock()
	inventory, moved := o.gc.inventory, o.gc.moveEpoch != 0
	o.gc.mu.Unlock()
	if coverage != nil && coverage.through != 0 && !moved && len(plan.Parts) != 0 && len(plan.Baseline) == 0 {
		// Copied and unrouted legacy bindings use a different read path.
		for _, d := range inventory.bindings {
			if len(d.VShards) == 0 {
				goto spill
			}
		}
		scratch := plan.youngScratch
		if scratch == nil {
			scratch = new([]byte)
		}
		for _, part := range plan.Parts {
			part.Spec.Source.Incarnation = o.partSource.Incarnation
			part.Spec.Source.Stream = o.partSource.Stream
			part.Spec.Source.Seq = next.NextPart
			p, err := packYoungPart(part, scratch)
			if err != nil || p.hasExpiry {
				// Idle expiry is a state change without an L0 application.
				// The disk writer also handles unsupported packed formats.
				goto spill
			}
			seal.charge += uint64(bindingBytes("", &p.descriptor)) + uint64(cap(p.slab)) + uint64(unsafe.Sizeof(*p)-unsafe.Sizeof(p.descriptor)) +
				uint64(cap(p.checkpoints))*uint64(unsafe.Sizeof(youngCheckpoint{}))
			seal.parts = append(seal.parts, p)
		}
		seal.files, seal.next.L0Through = coverage.files, coverage.through
		seal.charge += uint64(unsafe.Sizeof(*seal)) + uint64(cap(seal.parts))*uint64(unsafe.Sizeof(seal.parts[0]))
		for {
			if o.youngBudget.reserve(seal.charge) {
				seal.refs.Store(1)
				_ = o.publishSeal(plan.Commit, func() error {
					inventory := *o.gc.inventory
					inventory.young = append(slices.Clone(inventory.young), seal)
					o.gc.inventory = &inventory
					return nil
				})
				if o.stage != nil {
					o.stage("young-published")
				}
				return true, nil
			}
			seals := o.gc.youngSeals()
			if len(seals) == 0 {
				break
			}
			if err := o.installYoungPrefix(seals[:1], nil); err != nil {
				return false, err
			}
		}
	}
spill:
	return false, o.flushYoungLocked()
}

func (o *coreOwner) flushYoung() error {
	if o.youngBudget == nil {
		return nil
	}
	o.gc.fileMu.Lock()
	defer o.gc.fileMu.Unlock()
	return o.flushYoungLocked()
}

func (o *coreOwner) flushYoungLocked() error {
	for _, seal := range o.gc.youngSeals() {
		if err := o.installYoungPrefix([]*youngSeal{seal}, nil); err != nil {
			return err
		}
	}
	return nil
}

// Young compaction takes the oldest prefix of whole seals. A seal may span
// multiple groups or partitions, all of which must land in the same commit.
func (o *coreOwner) mergeYoung(stop <-chan struct{}, full bool) (bool, error) {
	o.gc.fileMu.Lock()
	defer o.gc.fileMu.Unlock()
	seals := o.gc.youngSeals()
	if len(seals) == 0 {
		return false, nil
	}
	limit, _, err := effectiveMergeLimit(o.dir)
	if err != nil {
		return false, err
	}
	var total, largest uint64
	count := 0
	interval := o.cfg.SealInterval
	if interval == 0 {
		interval = 10 * time.Second
	}
	old := time.Now().Add(-2 * interval)
	for i, seal := range seals[:min(len(seals), sealedMergeFanIn)] {
		var n uint64
		for _, p := range seal.parts {
			n += p.descriptor.Bytes
		}
		if n > limit-total {
			break
		}
		total += n
		largest = max(largest, n)
		if full || i+1 == sealedMergeFanIn && 2*total >= sealedMergeFanIn*largest {
			count = i + 1
			continue
		}
		if !seal.created.After(old) && i > 0 && 2*total >= sealedMergeFanIn*largest {
			count = i + 1
			break
		}
	}
	if count == 0 {
		return false, nil
	}
	mergeInflight.Add(total)
	defer mergeInflight.Add(0 - total)
	err = o.installYoungPrefix(seals[:count], stop)
	if errors.Is(err, v2part.ErrPartSizeLimit) {
		err = o.installYoungPrefix(seals[:1], stop)
	}
	if errors.Is(err, context.Canceled) {
		return false, nil
	}
	return err == nil, err
}

// installYoungPrefix requires fileMu. All output links precede the synced
// binding and frontier batch. The inventory swap and reader pins share gc.mu.
func (o *coreOwner) installYoungPrefix(seals []*youngSeal, stop <-chan struct{}) error {
	frontier := o.frontier.Load()
	next := seals[len(seals)-1].next
	scopes := make(map[mergeScope][]*packedYoungPart)
	var ordered []mergeScope
	for i, seal := range seals {
		if seal.next.NextPart != frontier.NextPart+uint64(i)+1 {
			return errors.New("young seal coverage is not a frontier prefix")
		}

		for _, p := range seal.parts {
			key := mergeScope{p.descriptor.Scope.Group, p.descriptor.Scope.Partition}
			if len(scopes[key]) == 0 {
				ordered = append(ordered, key)
			}
			scopes[key] = append(scopes[key], p)
		}
	}

	if next.L0Through <= frontier.L0Through {
		return errors.New("young L0 coverage did not advance")
	}
	stage, err := os.MkdirTemp(o.dir, ".merge-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	snapshot := o.db.NewSnapshot()
	defer snapshot.Close()
	batch := o.db.NewBatch()
	defer batch.Close()
	var bindings []sealedPartBinding
	var retained []string
	var committing bool
	defer func() {
		if !committing {
			for _, path := range retained {
				_ = os.Remove(path)
			}
		}
	}()
	var merged, writtenBytes uint64
	for i, key := range ordered {
		select {
		case <-stop:
			return context.Canceled
		default:
		}
		parts := scopes[key]
		path := filepath.Join(stage, fmt.Sprintf("output-%03d.sst", i))
		var d v2part.Descriptor
		var inputs []v2part.Descriptor
		if len(parts) > 1 {
			for _, p := range parts {
				inputs = append(inputs, p.descriptor)
			}
			retire := o.retireClock()
			bound, e := o.mergeAdmissionBound(snapshot, inputs, retire)
			if e != nil {
				return e
			}
			d, err = mergePartStreams(context.Background(), path, inputs, retire, bound, o.oldestInScope(inputs), true, stop,
				o.rollups.identities.partDict(), o.rollups.identities, func(i int, output v2part.PartID) (*mergeCursor, error) {
					return parts[i].openPacked(output)
				})
			merged++
			writtenBytes += d.Bytes
		} else {
			d, err = parts[0].writeSeal(path)
		}
		if err != nil {
			return err
		}
		if o.partWritten != nil {
			o.partWritten(path, d, inputs)
		}
		if o.stage != nil {
			o.stage("young-output-written")
		}
		binding, saved, err := retainSealedPart(o.dir, path, d)
		retained = append(retained, saved...)
		if err != nil {
			return err
		}
		bindings = append(bindings, binding)
	}
	if err := syncRetainedParts(o.dir); err != nil {
		return err
	}
	meta, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := stageSealBindings(batch, bindings, meta); err != nil {
		return err
	}
	o.gc.mu.Lock()
	committing = true
	err = batch.Commit(pebble.Sync)
	if err == nil {
		current := o.gc.inventory
		updated := current.with(bindings, nil)
		updated.young = slices.Clone(current.young[len(seals):])
		o.gc.inventory = updated
	}
	o.gc.mu.Unlock()
	if err != nil {
		return err
	}
	o.publishFrontier(next)
	o.gc.mergeRuns.Add(merged)
	o.gc.mergeWrittenBytes.Add(writtenBytes)
	o.gcDirty.Store(true)
	coreWake(o.work)
	if o.stage != nil {
		o.stage("young-output-installed")
	}
	for _, seal := range seals {
		err = errors.Join(err, unlinkL0(seal.files))
		o.durableSeals.Add(1)
		o.sealNames.Add(seal.names)
		o.sealPoints.Add(seal.points)
		seal.release()
	}
	if err == nil && o.stage != nil {
		o.stage("young-l0-retired")
	}
	return err
}
