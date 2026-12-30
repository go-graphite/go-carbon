package v2core

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"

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
	descriptor v2part.Descriptor
	metrics    []youngPartMetric
	records    []sealrollup.Record
	envelopes  []byte
}

func retainYoungPart(plan plannedRollupPart) (youngPart, error) {
	if plan.Generation == 0 {
		return youngPart{}, errors.New("young-part replay requires ID keys")
	}
	for digest := range v2part.TablePolicies(plan.Spec.Policies) {
		resolved, ok := v2part.ResolvePolicy(digest)
		if !ok || len(resolved.Config.Archives) < 2 {
			return youngPart{}, errors.New("young-part replay requires exact history orders")
		}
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
	spec := plan.Spec
	p := youngPart{
		descriptor: v2part.Descriptor{
			Scope: spec.Scope, Source: spec.Source, DictGeneration: plan.Generation,
			Coverage: v2part.Coverage{
				MinClock: spec.MinClock, MinTime: spec.MinTime, MaxTime: spec.MaxTime,
				MinExpiry: spec.MinExpiry, MaxExpiry: spec.MaxExpiry,
				Policies: slices.Clone(spec.Policies),
			},
		},
		metrics:   make([]youngPartMetric, 0, metrics),
		records:   make([]sealrollup.Record, 0, records),
		envelopes: make([]byte, 0, envelopeBytes),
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

func (p *youngPart) metric(i int) (youngPartMetric, []sealrollup.Record, []byte) {
	m := p.metrics[i]
	var recordStart, valueStart uint32
	if i > 0 {
		recordStart, valueStart = p.metrics[i-1].recordEnd, p.metrics[i-1].valueEnd
	}
	return m, p.records[recordStart:m.recordEnd], p.envelopes[valueStart:m.valueEnd]
}

func (p *youngPart) open(output v2part.PartID) (*mergeCursor, error) {
	scope := p.descriptor.Scope
	ident, err := scopePrefix(scope.Group, 0, scope.Partition, true)
	if err != nil {
		return nil, err
	}
	shardAt := len(ident) - 10
	ident = append(append(ident, scope.Part[:]...), 0, 0, 0, 0)
	c := &mergeCursor{
		part: output, seq: p.descriptor.Source.Seq, ident: ident,
		name: len(ident) - 4, tail: partKeyTail(true),
		key: v2part.Key{Group: scope.Group, Part: output, Partition: scope.Partition, ByID: true},
	}
	i := 0
	c.readMemoryMetric = func(c *mergeCursor) (bool, error) {
		if i >= len(p.metrics) {
			return false, nil
		}
		m, records, envelope := p.metric(i)
		i++
		c.key.VShard, c.key.Local = m.shard, m.local
		binary.BigEndian.PutUint16(c.ident[shardAt:], m.shard)
		binary.BigEndian.PutUint32(c.ident[c.name:], m.local)
		c.memoryRecords = records
		// Form the same run boundaries as the seal writer. A saturated
		// run rewinds to the start of the next slot so its versions stay together.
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
					return false, errors.New("young-part slot versions exceed a dense run")
				}
			}
			plain := r.Kind == sealrollup.KindRaw
			for j := lo + 1; plain && j < hi; j++ {
				plain = records[j].Kind == sealrollup.KindRaw && records[j].Slot > records[j-1].Slot
			}
			c.blocks = append(c.blocks, mergeBlock{archive: uint32(r.Archive), slot: r.Slot, start: lo, end: hi, memoryPlain: plain})
			lo = hi
		}
		return true, c.readEnvelope(envelope)
	}
	return c, nil
}

func mergeYoungParts(path string, parts []youngPart, retire, bound int64, prefix bool, identities *PolicyCatalog) (v2part.Descriptor, error) {
	inputs := make([]v2part.Descriptor, len(parts))
	for i := range parts {
		inputs[i] = parts[i].descriptor
	}
	return mergePartStreams(context.Background(), path, inputs, retire, bound, prefix, nil, identities.partDict(), identities,
		func(i int, output v2part.PartID) (*mergeCursor, error) { return parts[i].open(output) })
}
