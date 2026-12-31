package v2core

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/partsrun"
)

// OpenServingWriter opens the exclusive writer and returns a snapshot source
// for readers of its committed applications. Stop those readers before Close.
func OpenServingWriter(ctx context.Context, root string) (*Writer, func() (*Snapshot, error), error) {
	writer, err := openWriter(ctx, root, true, nil)
	if err != nil {
		return nil, nil, err
	}
	return writer, writer.owner.Snapshot, nil
}

// LiveIntakeGeneration identifies the latest durable intake publication in
// the serving owner, which may be ahead of this snapshot's view.
func (s *Snapshot) LiveIntakeGeneration() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return 0, os.ErrClosed
	}
	return s.owner.intakeGeneration.Load(), nil
}

func (e *Engine) publishPending(runs []pendingRun, meta catalog, stats L0Stats) {
	e.mu.Lock()
	defer e.mu.Unlock()
	next := *e.ownerView
	next.livePending = append(slices.Clip(next.livePending), runs)
	next.meta, next.l0Stats = meta, stats
	e.ownerView = &next
	e.intakeGeneration.Add(1)
}

func selectPendingSlots(rows map[string][26]byte, scope v2part.Scope, key pendingRunKey, samples []pendingSample, slots []v2part.SlotRange) error {
	for _, span := range slots {
		start, _ := slices.BinarySearchFunc(samples, span.From, func(sample pendingSample, from int64) int {
			return cmp.Compare(int64(sample.slot), from)
		})
		for _, sample := range samples[start:] {
			if int64(sample.slot) >= span.Until {
				break
			}
			if err := addPendingSample(rows, scope, key, sample); err != nil {
				return err
			}
		}
	}
	return nil
}

func (v *ownerView) pendingScopeRows(ctx context.Context, scope v2part.Scope) (map[string][26]byte, error) {
	recovered := v.pending[scope]
	if len(v.livePending) == 0 {
		return recovered, nil
	}
	out := make(map[string][26]byte, len(recovered))
	maps.Copy(out, recovered)
	for _, runs := range v.livePending {
		for _, run := range runs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			_, shard, _ := UnpackID(run.key.id)
			if run.key.partition != scope.Partition || run.key.part != scope.Part ||
				scope.VShard != v2part.GroupVShard && scope.VShard != shard {
				continue
			}
			for _, sample := range run.samples {
				if err := addPendingSample(out, scope, run.key, sample); err != nil {
					return nil, err
				}
			}
		}
	}
	return out, nil
}

// VisitPolicies enumerates the policies admitted by a packed snapshot.
func (s *Snapshot) VisitPolicies(ctx context.Context, visit func(ApplicationPolicy) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return os.ErrClosed
	}
	if s.view.packed == nil {
		return errors.New("native read requires a packed dictionary")
	}
	for _, policy := range s.view.packed.byID {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(policy); err != nil {
			return err
		}
	}
	return nil
}

// indexRecoveredPending builds the same name/slot index for recovered and live
// runs. This writer never changes the admitted parts while it owns the root.
func (e *Engine) indexRecoveredPending(ctx context.Context) error {
	byKey := make(map[pendingRunKey][]pendingSample)
	for _, scope := range e.pending {
		for encoded, record := range scope {
			if err := ctx.Err(); err != nil {
				return err
			}
			key, err := v2part.Decode([]byte(encoded))
			if err != nil {
				return err
			}
			row, order, correction, err := sealrollup.ReadRecord(record[:])
			if err != nil {
				return err
			}
			run := pendingRunKey{key.Partition, key.Part, packID(key.VShard, key.Local), key.Archive}
			byKey[run] = append(byKey[run], pendingSample{
				slot: uint32(key.BlockStart), correction: correction,
				Sample: partsrun.Sample{Time: row.Time, Bits: row.Bits, Sequence: order},
			})
		}
	}
	runs := make([]pendingRun, 0, len(byKey))
	for key, samples := range byKey {
		slices.SortFunc(samples, func(a, b pendingSample) int { return cmp.Compare(a.slot, b.slot) })
		runs = append(runs, pendingRun{key, samples})
	}
	slices.SortFunc(runs, func(a, b pendingRun) int { return comparePendingRun(a.key, b.key) })
	if len(runs) != 0 {
		e.ownerView.livePending = [][]pendingRun{runs}
	}
	e.pending, e.ownerView.pending = nil, nil
	return nil
}

func findPendingRun(runs []pendingRun, key pendingRunKey) []pendingSample {
	i, found := slices.BinarySearchFunc(runs, key, func(run pendingRun, key pendingRunKey) int {
		return comparePendingRun(run.key, key)
	})
	if !found {
		return nil
	}
	return runs[i].samples
}

// VisitIntakeTimes finds committed G41 cells affecting a metric's rollups.
// Only a serving writer has an indexed pending view.
func (s *Snapshot) VisitIntakeTimes(ctx context.Context, scope v2part.Scope, id uint64, oldest int64, visit func(int64)) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.owner == nil {
		return os.ErrClosed
	}
	key := pendingRunKey{partition: scope.Partition, part: scope.Part, id: id}
	for _, runs := range s.view.livePending {
		for _, sample := range findPendingRun(runs, key) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if sample.Time >= oldest && graphiteCorrection(sample.Sequence, sample.correction) {
				visit(sample.Time)
			}
		}
	}
	return ctx.Err()
}
