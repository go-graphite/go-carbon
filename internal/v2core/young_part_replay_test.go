package v2core

import (
	"context"
	"errors"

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
	descriptor v2part.Descriptor
	metrics    []youngPartMetric
	records    []sealrollup.Record
	envelopes  []byte
	encoded    []byte
	packed     *packedYoungPart
}

func retainYoungPart(plan plannedRollupPart) (youngPart, error) {
	if plan.Generation == 0 {
		return youngPart{}, errors.New("scalar young part requires ID keys")
	}
	v2part.RegisterPolicies(plan.Spec.Policies)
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
		descriptor: plan.Spec.Descriptor(),
		metrics:    make([]youngPartMetric, 0, metrics),
		records:    make([]sealrollup.Record, 0, records),
		envelopes:  make([]byte, 0, envelopeBytes),
	}
	p.descriptor.DictGeneration = plan.Generation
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

func (p *youngPart) openScalar(output v2part.PartID) (*mergeCursor, error) {
	c, err := newYoungMemoryCursor(p.descriptor, output)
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
				return p.packed.openPacked(output)
			default:
				return p.openScalar(output)
			}
		})
}

func retainYoungPacked(plan plannedRollupPart) (youngPart, error) {
	packed, err := packYoungPart(plan)
	if err != nil {
		return youngPart{}, err
	}
	return youngPart{descriptor: packed.descriptor, packed: packed}, nil
}
