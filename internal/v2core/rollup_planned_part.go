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
	native := part.Spec.Source.Seq != 0
	var orders v2part.OrderEncoding
	for _, segment := range part.Segments {
		first := true
		for i, kv := range segment.tuples {
			if first && native && kv.summary != (orders == v2part.SummaryOrders) {
				orders = v2part.ExactOrders
				if kv.summary {
					orders = v2part.SummaryOrders
				}
				if err = w.SetOrderEncoding(orders); err != nil {
					return v2part.Descriptor{}, err
				}
			}
			first = kv.end != 0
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
	} else {
		w.IndexNames(rollupNameLifecycle)
	}
	return w, nil
}

func rollupNameLifecycle(value []byte) (bool, error) {
	meta, _, err := decodeRollupMetadataHeader(value)
	return meta.Expired || meta.ResetOrder != 0 || meta.BaselineOrder != 0, err
}

func summarySealRecord(prior, r *sealrollup.Record) bool {
	return r.Kind == sealrollup.KindRaw && r.Upto == 0 && (prior == nil || mergeSlotLess(*prior, *r))
}

// A single archive has no propagation history clock; legacy resets still do.
func summaryPolicy(config sealrollup.Config, metadata *RollupMetadata) bool {
	return len(config.Archives) == 1 && (metadata.Version >= 4 || metadata.ResetOrder == 0)
}
