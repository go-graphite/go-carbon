package v2core

import (
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// writePlannedRollupTuples writes the planner's tuples straight into the shared
// dense writer: each key is formatted once, only where a run or envelope
// starts, and the writer validates order and scope using the planner's route. The part
// bytes and descriptor equal writePlannedRollupPart over the encoded keys.
func writePlannedRollupTuples(path string, part plannedRollupPart) (v2part.Descriptor, error) {
	w, err := newPlannedRollupWriter(path, part.Spec, part.Generation)
	if err != nil {
		return v2part.Descriptor{}, err
	}
	defer w.Abort()
	var shards []uint16
	for _, segment := range part.Segments {
		next := 0
		for i, kv := range segment.tuples {
			if i == next {
				orders, n := sealOrderEncoding(len(segment.tuples)-i, func(j int) (*sealrollup.Record, []byte) {
					return segment.payload(segment.tuples[i+j])
				}, part.Spec.Source.Seq != 0)
				next = i + n
				if err = w.SetOrderEncoding(orders); err != nil {
					return v2part.Descriptor{}, err
				}
			}
			if len(shards) == 0 || shards[len(shards)-1] != kv.vshard {
				shards = append(shards, kv.vshard)
			}
			// Ranks order tuples within a segment; each segment's first tuple
			// is checked against the previous segment by name.
			rank := kv.rank
			record, value := segment.payload(kv)
			if part.Generation != 0 {
				// An ID-keyed tuple's rank is its dictionary ID.
				if record != nil {
					err = w.SetPlannedIDRecord(kv.vshard, rank, record)
				} else {
					err = w.SetPlannedIDMetadata(kv.vshard, rank, value)
				}
				if err != nil {
					return v2part.Descriptor{}, err
				}
				continue
			}
			if i == 0 {
				rank = 0
			}
			name := segment.name(kv)
			if record != nil {
				err = w.SetPlannedRecord(kv.vshard, rank, name, record)
			} else {
				err = w.SetPlannedMetadata(kv.vshard, rank, name, value)
			}
			if err != nil {
				return v2part.Descriptor{}, err
			}
		}
	}
	d, err := w.Close()
	if err != nil {
		return v2part.Descriptor{}, err
	}
	d.VShards = shards
	return d, d.Validate()
}

func newPlannedRollupWriter(path string, spec v2part.Spec, generation uint64) (*v2part.DenseWriter, error) {
	w, err := v2part.NewDenseWriter(path, spec)
	if err != nil {
		return nil, err
	}
	// Size-tier merges rewrite fresh seal parts at the rest level.
	w.SealCompression()
	if generation != 0 {
		if err := w.IDKeyed(generation); err != nil {
			_ = w.Abort()
			return nil, err
		}
	}
	return w, nil
}

// Only the native planned-part handoff calls this selector, after the owner
// assigns Seq. Copy/repack writers retain exact orders. The envelope terminates
// the whole name, so uniqueness is checked across dense-run boundaries too.
func sealOrderEncoding(n int, at func(int) (*sealrollup.Record, []byte), native bool) (v2part.OrderEncoding, int) {
	unique := true
	var prior *sealrollup.Record
	for i := 0; i < n; i++ {
		r, envelope := at(i)
		if r == nil {
			m, _, err := decodeRollupMetadataHeader(envelope)
			policy, ok := v2part.ResolvePolicy(m.Frontier.Policy)
			if native && unique && err == nil && ok && summaryPolicy(policy.Config, &m) {
				return v2part.SummaryOrders, i + 1
			}
			return v2part.ExactOrders, i + 1
		}
		unique = unique && summarySealRecord(prior, r)
		prior = r
	}
	return v2part.ExactOrders, n
}

func summarySealRecord(prior, r *sealrollup.Record) bool {
	return r.Kind == sealrollup.KindRaw && r.Upto == 0 && (prior == nil || mergeSlotLess(*prior, *r))
}

// A single archive has no propagation history clock; legacy resets still do.
func summaryPolicy(config sealrollup.Config, metadata *RollupMetadata) bool {
	return len(config.Archives) == 1 && (metadata.Version >= 4 || metadata.ResetOrder == 0)
}
