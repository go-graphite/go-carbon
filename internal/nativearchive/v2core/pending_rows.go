package v2core

import (
	"cmp"
	"context"
	"errors"
	"iter"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/partsrun"
)

// A run keeps the immutable partition and part identity assigned by the
// converter. The packed group is implicit in this owner's dictionary.
type pendingRunKey struct {
	partition int64
	part      v2part.PartID
	id        uint64
	archive   uint32
}

type pendingSample struct {
	slot       uint32
	correction bool
	partsrun.Sample
}

type pendingRun struct {
	key     pendingRunKey
	samples []pendingSample
}

func (e *Engine) replayRuns(ctx context.Context, rows iter.Seq2[v2part.Row, error]) ([]pendingRun, int, error) {
	byRun := make(map[pendingRunKey][]pendingSample)
	count, limit := 0, e.l0RowLimit()
	for row, err := range rows {
		if err != nil {
			return nil, 0, err
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if count == limit {
			return nil, 0, errL0Limit
		}
		k, err := partsformat.Decode(row.Key)
		if err != nil {
			return nil, 0, err
		}
		id, ok := e.packed.byName[string(k.Metric)]
		if !ok || k.Group != e.packed.header.Group || k.Ordinal != 0 ||
			k.Archive >= partsformat.IDArchiveLimit || k.BlockStart < 0 || k.BlockStart > math.MaxUint32 {
			return nil, 0, errors.New("replay requires a named data row of the packed owner")
		}
		key := pendingRunKey{k.Partition, k.Part, id, k.Archive}
		policy, _, err := e.pendingScope(key)
		if err != nil {
			return nil, 0, err
		}
		sample, order, correction, err := sealrollup.ReadRecord(row.Value)
		if err != nil {
			return nil, 0, err
		}
		p := pendingSample{slot: uint32(k.BlockStart), correction: correction,
			Sample: partsrun.Sample{Time: sample.Time, Bits: sample.Bits, Sequence: order}}
		if err := validatePendingSample(key.partition, policy, p); err != nil {
			return nil, 0, err
		}
		byRun[key] = append(byRun[key], p)
		count++
	}
	runs := make([]pendingRun, 0, len(byRun))
	for key, samples := range byRun {
		slices.SortStableFunc(samples, func(a, b pendingSample) int { return cmp.Compare(a.slot, b.slot) })
		runs = append(runs, pendingRun{key, samples})
	}
	slices.SortFunc(runs, func(a, b pendingRun) int { return comparePendingRun(a.key, b.key) })
	return runs, count, nil
}

func comparePendingRun(a, b pendingRunKey) int {
	return cmp.Or(cmp.Compare(a.partition, b.partition), slices.Compare(a.part[:], b.part[:]),
		cmp.Compare(a.id, b.id), cmp.Compare(a.archive, b.archive))
}

func (e *Engine) pendingScope(k pendingRunKey) (sealrollup.Archive, v2part.Scope, error) {
	p, ok := e.packed.byID[k.id]
	if !ok || uint64(k.archive) >= uint64(len(p.config.Archives)) {
		return sealrollup.Archive{}, v2part.Scope{}, errors.New("replay row lacks a committed policy")
	}
	_, shard, _ := UnpackID(k.id)
	scope := v2part.Scope{Group: p.Group, VShard: shard, Partition: k.partition, Part: k.part}
	groupScope := scope
	groupScope.VShard = v2part.GroupVShard
	_, shardOK := e.byScope[scope]
	_, groupOK := e.byScope[groupScope]
	if shardOK == groupOK {
		return sealrollup.Archive{}, v2part.Scope{}, errors.New("replay row must match one committed part scope")
	}
	if groupOK {
		scope = groupScope
	}
	return p.config.Archives[k.archive], scope, nil
}

func validatePendingSample(partition int64, archive sealrollup.Archive, p pendingSample) error {
	if p.Time <= 0 || p.Time > math.MaxUint32 || p.Sequence == 0 ||
		p.Time%archive.Step != 0 || (p.Time/archive.Step)%archive.Count != int64(p.slot) ||
		v2part.MonthPartition(p.Time) != partition {
		return errors.New("replay row disagrees with its committed archive or partition")
	}
	return nil
}
