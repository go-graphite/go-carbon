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

func (p *packedYoungPart) retain() { p.refs.Add(1) }

func (p *packedYoungPart) release() {
	if p.refs.Add(-1) == 0 {
		p.slab, p.checkpoints = nil, nil
		p.budget.bytes.Add(0 - p.charge)
	}
}

type sealCoverage struct {
	files    []string
	replayed bool
	young    bool
}

type youngSeal struct {
	parts         []*packedYoungPart
	next          coreFrontier
	files         []string
	created       time.Time
	points, names uint64
}

// The seal owns fileMu. Drain earlier coverage before using the classic writer,
// so a synced classic frontier never jumps over an undurable seal.
func (o *coreOwner) tryPublishYoung(plan coreSealPlan, points int, next coreFrontier, coverage *sealCoverage) (bool, error) {
	seal := youngSeal{next: next, created: time.Now(), points: uint64(points), names: uint64(plan.Names)}
	o.gc.mu.Lock()
	inventory, moved := o.gc.inventory, o.gc.moveEpoch != 0
	o.gc.mu.Unlock()
	var charge uint64
	if coverage != nil && len(coverage.files) != 0 && !coverage.replayed && !moved && len(plan.Parts) != 0 && len(plan.Baseline) == 0 {
		// Copied and unrouted legacy bindings use a different read path.
		for _, d := range inventory.bindings {
			if len(d.VShards) == 0 {
				goto spill
			}
		}
		for _, part := range plan.Parts {
			part.Spec.Source.Incarnation = o.partSource.Incarnation
			part.Spec.Source.Stream = o.partSource.Stream
			part.Spec.Source.Seq = next.NextPart
			p, err := packYoungPart(part)
			if err != nil || p.hasExpiry {
				// Idle expiry is a state change without an L0 application.
				// The disk writer also handles unsupported packed formats.
				goto spill
			}
			p.charge = uint64(bindingBytes("", &p.descriptor)) + uint64(cap(p.slab)) + uint64(unsafe.Sizeof(*p)-unsafe.Sizeof(p.descriptor)) +
				uint64(cap(p.checkpoints))*uint64(unsafe.Sizeof(youngCheckpoint{}))
			seal.parts = append(seal.parts, p)
			charge += p.charge
		}
		seal.files = coverage.files
		for {
			if o.youngBudget.reserve(charge) {
				for _, p := range seal.parts {
					p.budget = o.youngBudget
					p.refs.Store(1)
				}
				o.youngSeals = append(o.youngSeals, seal)
				o.sealPubMu.Lock()
				o.gc.mu.Lock()
				o.gc.inventory = o.gc.inventory.withYoung(append(slices.Clone(o.gc.inventory.young), seal.parts...))
				o.gc.mu.Unlock()
				o.sealDurable = true
				if plan.Commit != nil {
					plan.Commit()
				}
				o.sealPubMu.Unlock()
				if o.stage != nil {
					o.stage("young-published")
				}
				return true, nil
			}
			if len(o.youngSeals) == 0 {
				break
			}
			if err := o.installYoungPrefix(1, nil, false); err != nil {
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
	for len(o.youngSeals) != 0 {
		if err := o.installYoungPrefix(1, nil, false); err != nil {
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
	if len(o.youngSeals) == 0 {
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
	for i, seal := range o.youngSeals[:min(len(o.youngSeals), sealedMergeFanIn)] {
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
	err = o.installYoungPrefix(count, stop, count > 1)
	if errors.Is(err, v2part.ErrPartSizeLimit) {
		err = o.installYoungPrefix(1, stop, false)
	}
	if errors.Is(err, context.Canceled) {
		return false, nil
	}
	return err == nil, err
}

type youngScope struct {
	group     v2part.Group
	partition int64
}

// installYoungPrefix requires fileMu. All output links precede the synced
// binding and frontier batch. The inventory swap and reader pins share gc.mu.
func (o *coreOwner) installYoungPrefix(count int, stop <-chan struct{}, merge bool) error {
	seals := o.youngSeals[:count]
	frontier := o.frontier.Load()
	next := seals[count-1].next
	next.L0Through = frontier.L0Through
	scopes := make(map[youngScope][]*packedYoungPart)
	var ordered []youngScope
	var partCount int
	for i, seal := range seals {
		if seal.next.NextPart != frontier.NextPart+uint64(i)+1 {
			return errors.New("young seal coverage is not a frontier prefix")
		}
		for _, file := range seal.files {
			seq, err := l0FileSequence(file)
			if err != nil {
				return err
			}
			if seq <= next.L0Through {
				return fmt.Errorf("invalid young L0 coverage at %s", file)
			}
			next.L0Through = seq
		}
		for _, p := range seal.parts {
			partCount++
			key := youngScope{p.descriptor.Scope.Group, p.descriptor.Scope.Partition}
			if len(scopes[key]) == 0 {
				ordered = append(ordered, key)
			}
			scopes[key] = append(scopes[key], p)
		}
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
		if merge && len(parts) > 1 {
			for _, p := range parts {
				inputs = append(inputs, p.descriptor)
			}
			retire := o.retireClock()
			bound, e := o.mergeAdmissionBound(snapshot, inputs, retire)
			if e != nil {
				return e
			}
			d, err = mergePartStreams(context.Background(), path, inputs, retire, bound, o.oldestInScope(inputs), stop,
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
		if err := batch.Set(binding.Key, binding.Value, nil); err != nil {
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
	if err := batch.Set(coreMetaKey, meta, nil); err != nil {
		return err
	}
	o.gc.mu.Lock()
	committing = true
	err = batch.Commit(pebble.Sync)
	if err == nil {
		current := o.gc.inventory
		o.gc.inventory = current.with(bindings, nil).withYoung(slices.Clone(current.young[partCount:]))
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
	var files []string
	for _, seal := range o.youngSeals {
		files = append(files, seal.files...)
	}
	// Queued suffix seals remain covered only by L0.
	err = retireCoveredL0(files, next.L0Through)
	for _, seal := range seals {
		o.durableSeals.Add(1)
		o.sealNames.Add(seal.names)
		o.sealPoints.Add(seal.points)
		for _, p := range seal.parts {
			p.release()
		}
	}
	copy(o.youngSeals, o.youngSeals[count:])
	clear(o.youngSeals[len(o.youngSeals)-count:])
	o.youngSeals = o.youngSeals[:len(o.youngSeals)-count]
	if err == nil && o.stage != nil {
		o.stage("young-l0-retired")
	}
	return err
}
