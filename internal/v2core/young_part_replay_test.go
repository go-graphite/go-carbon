package v2core

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// This is an offline retention policy for ID-keyed history parts. The
// planner recycles its storage on Commit/Abort, so the part owns scalar
// records and envelopes. A metric is identified by its (vshard, local ID).
type youngPartMetric struct {
	recordEnd uint32
	valueEnd  uint32
	local     uint32
	shard     uint16
}

type youngPart struct {
	descriptor   v2part.Descriptor
	metrics      []youngPartMetric
	records      []sealrollup.Record
	envelopes    []byte
	encoded      []byte
	packed       []byte
	packedGroup  uint16
	packedPolicy *v2part.SealedPolicy
}

func checkYoungHistoryPlan(plan plannedRollupPart) error {
	if plan.Generation == 0 {
		return errors.New("young-part replay requires ID keys")
	}
	for digest := range v2part.TablePolicies(plan.Spec.Policies) {
		resolved, ok := v2part.ResolvePolicy(digest)
		if !ok || len(resolved.Config.Archives) < 2 {
			return errors.New("young-part replay requires exact history orders")
		}
	}
	return nil
}

func retainYoungPart(plan plannedRollupPart) (youngPart, error) {
	if err := checkYoungHistoryPlan(plan); err != nil {
		return youngPart{}, err
	}
	var records, metrics, envelopeBytes int
	for _, segment := range plan.Segments {
		for _, kv := range segment {
			if kv.record == nil {
				metrics++
				envelopeBytes += len(kv.value)
			} else {
				records++
			}
		}
	}
	p := youngPart{
		descriptor: youngReplayDescriptor(plan),
		metrics:    make([]youngPartMetric, 0, metrics),
		records:    make([]sealrollup.Record, 0, records),
		envelopes:  make([]byte, 0, envelopeBytes),
	}
	for _, segment := range plan.Segments {
		for _, kv := range segment {
			if kv.record != nil {
				p.records = append(p.records, *kv.record)
				continue
			}
			p.envelopes = append(p.envelopes, kv.value...)
			p.metrics = append(p.metrics, youngPartMetric{
				recordEnd: uint32(len(p.records)), valueEnd: uint32(len(p.envelopes)),
				local: kv.rank, shard: kv.vshard,
			})
		}
	}
	return p, nil
}

func youngReplayDescriptor(plan plannedRollupPart) v2part.Descriptor {
	spec := plan.Spec
	return v2part.Descriptor{
		Scope: spec.Scope, Source: spec.Source, DictGeneration: plan.Generation,
		Coverage: v2part.Coverage{
			MinClock: spec.MinClock, MinTime: spec.MinTime, MaxTime: spec.MaxTime,
			MinExpiry: spec.MinExpiry, MaxExpiry: spec.MaxExpiry,
			Policies: slices.Clone(spec.Policies),
		},
	}
}

func (p *youngPart) metric(i int) (youngPartMetric, []sealrollup.Record, []byte) {
	m := p.metrics[i]
	var recordStart, valueStart uint32
	if i > 0 {
		recordStart, valueStart = p.metrics[i-1].recordEnd, p.metrics[i-1].valueEnd
	}
	return m, p.records[recordStart:m.recordEnd], p.envelopes[valueStart:m.valueEnd]
}

func (p *youngPart) newMemoryCursor(output v2part.PartID) (*mergeCursor, error) {
	scope := p.descriptor.Scope
	ident, err := scopePrefix(scope.Group, 0, scope.Partition, true)
	if err != nil {
		return nil, err
	}
	ident = append(append(ident, scope.Part[:]...), 0, 0, 0, 0)
	return &mergeCursor{
		part: output, seq: p.descriptor.Source.Seq, ident: ident,
		name: len(ident) - 4, tail: partKeyTail(true),
		key: v2part.Key{Group: scope.Group, Part: output, Partition: scope.Partition, ByID: true},
	}, nil
}

func (p *youngPart) openScalar(output v2part.PartID) (*mergeCursor, error) {
	c, err := p.newMemoryCursor(output)
	if err != nil {
		return nil, err
	}
	i := 0
	c.readMemoryMetric = func(c *mergeCursor) (bool, error) {
		if i >= len(p.metrics) {
			return false, nil
		}
		m, records, envelope := p.metric(i)
		i++
		if err := setYoungCursorRows(c, m.shard, m.local, records); err != nil {
			return false, err
		}
		return true, c.readEnvelope(envelope)
	}
	return c, nil
}

func setYoungCursorRows(c *mergeCursor, shard uint16, local uint32, records []sealrollup.Record) error {
	c.key.VShard, c.key.Local = shard, local
	binary.BigEndian.PutUint16(c.ident[c.name-len(c.key.Part)-10:], shard)
	binary.BigEndian.PutUint32(c.ident[c.name:], local)
	c.memoryRecords = records
	// Match the native seal writer's run boundaries, including versions
	// sharing a slot at the end of a full run.
	for lo := 0; lo < len(records); {
		r := records[lo]
		hi := lo + 1
		for hi < len(records) && hi-lo < v2part.MaxDenseSlots && records[hi].Archive == r.Archive {
			hi++
		}
		if hi < len(records) && records[hi].Archive == r.Archive && records[hi].Slot == records[hi-1].Slot {
			for hi > lo && records[hi-1].Slot == records[hi].Slot {
				hi--
			}
			if hi == lo {
				return errors.New("young-part slot versions exceed a dense run")
			}
		}
		plain := r.Kind == sealrollup.KindRaw
		for j := lo + 1; plain && j < hi; j++ {
			plain = records[j].Kind == sealrollup.KindRaw && records[j].Slot > records[j-1].Slot
		}
		c.blocks = append(c.blocks, mergeBlock{archive: uint32(r.Archive), slot: r.Slot, start: lo, end: hi, memoryPlain: plain})
		lo = hi
	}
	return nil
}

func mergeYoungParts(path string, parts []youngPart, retire, bound int64, prefix bool, identities *PolicyCatalog) (v2part.Descriptor, error) {
	inputs := make([]v2part.Descriptor, len(parts))
	var buffers sstable.BufferPool
	if len(parts) != 0 && parts[0].encoded != nil {
		buffers.Init(2*len(parts) + 2)
		defer buffers.Release()
	}
	for i := range parts {
		inputs[i] = parts[i].descriptor
	}
	return mergePartStreams(context.Background(), path, inputs, retire, bound, prefix, nil, identities.partDict(), identities,
		func(i int, output v2part.PartID) (*mergeCursor, error) {
			p := &parts[i]
			switch {
			case p.encoded != nil:
				return p.openEncoded(output, &buffers)
			case p.packed != nil:
				return p.openPacked(output)
			default:
				return p.openScalar(output)
			}
		})
}
