package v2core

import (
	"bytes"
	"encoding/binary"
	"iter"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type byteSealPlan struct {
	coreSealPlan
	Files     []byteSealFile
	PartSpecs []v2part.Spec
}

type byteSealKV struct {
	Key, Value []byte
	Record     *sealrollup.Record
	Name       v2part.ID
}

func (kv byteSealKV) encodedValue() []byte {
	if kv.Record != nil {
		return sealrollup.EncodeRecord(*kv.Record)
	}
	return kv.Value
}

type byteSealFile []byteSealKV

func (f byteSealFile) encoded() []KV {
	out := make([]KV, len(f))
	for i, kv := range f {
		out[i] = KV{Key: kv.Key, Value: kv.encodedValue()}
	}
	return out
}

// plan is the test view of the production planner: planParts with every
// planned part expanded into the encoded Files/PartSpecs form that the planner
// returned before the tuple handoff. Existing plan tests and goldens read it.
func (r *coreRollups) plan(in coreSealInput) (byteSealPlan, error) {
	out, err := r.planParts(in)
	if err != nil {
		return byteSealPlan{}, err
	}
	orderProofPlanned(r, &out)
	files, specs := expandPlannedParts(out.Parts, plannedOwners(r))
	out.Parts = nil
	return byteSealPlan{coreSealPlan: out, Files: files, PartSpecs: specs}, nil
}

// plannedOwners maps each planned tuple back to its metric through the
// planner's stages: records by address, envelopes by name. The reference key
// builder takes the name and vshard from that metric, not from the tuple, so a
// tuple carrying the wrong name or vshard changes the reference bytes.
func plannedOwners(r *coreRollups) func(decodedPlannedKV) *PolicyIdentity {
	byRecord := map[*sealrollup.Record]*PolicyIdentity{}
	byName := map[v2part.ID]*PolicyIdentity{}
	for i := range r.lanes {
		lane := &r.lanes[i]
		for _, ref := range lane.ranked {
			m, records := r.stageMetrics[ref.stage], lane.stageRecords(&r.stages[ref.stage])
			records = records[:cap(records)] // with the superseded versions
			for j := range records {
				byRecord[&records[j]] = m
			}
			byName[m.metricName()] = m
		}
	}
	return func(kv decodedPlannedKV) *PolicyIdentity {
		if kv.record != nil {
			return byRecord[kv.record]
		}
		return byName[kv.name]
	}
}

// expandPlannedParts is the pre-handoff key builder, kept as the reference
// byte path: one full GCP3 key per record and per envelope.
func expandPlannedParts(parts []plannedRollupPart, owner func(decodedPlannedKV) *PolicyIdentity) ([]byteSealFile, []v2part.Spec) {
	var files []byteSealFile
	var specs []v2part.Spec
	for _, part := range parts {
		s := part.Spec.Scope
		prefix, _, err := v2part.GroupRange(s.Group)
		if err != nil {
			panic(err)
		}
		var file byteSealFile
		for _, segment := range part.Segments {
			for kv := range segment.decoded() {
				m := owner(kv)
				if m == nil {
					panic("planned tuple without a planner stage")
				}
				archive, slot := rollupMetadataArchive, int64(0)
				if kv.record != nil {
					archive, slot = uint32(kv.record.Archive), kv.record.Slot
				}
				key := append([]byte(nil), prefix...)
				key = binary.BigEndian.AppendUint16(key, m.vshard)
				key = binary.BigEndian.AppendUint64(key, uint64(s.Partition)^(1<<63))
				key = append(key, s.Part[:]...)
				key = binary.BigEndian.AppendUint32(key, uint32(len(m.metricName())))
				key = append(key, m.metricName()...)
				key = binary.BigEndian.AppendUint32(key, archive)
				key = binary.BigEndian.AppendUint64(key, uint64(slot)^(1<<63))
				key = binary.BigEndian.AppendUint32(key, 0)
				file = append(file, byteSealKV{Key: key, Value: kv.value, Record: kv.record, Name: m.metricName()})
			}
		}
		files = append(files, file)
		specs = append(specs, part.Spec)
	}
	return files, specs
}

// writePlannedRollupPart is the full-key writer used by the byte oracle.
func writePlannedRollupPart(path string, file byteSealFile, spec v2part.Spec) (v2part.Descriptor, error) {
	w, err := v2part.NewDenseWriter(path, spec)
	if err != nil {
		return v2part.Descriptor{}, err
	}
	defer w.Abort()
	// Size-tier merges rewrite fresh seal parts at the rest level.
	w.SealCompression()
	w.IndexNames(rollupNameLifecycle)
	var shards []uint16
	var prefix []byte
	next := 0
	for i, kv := range file {
		if i == next {
			orders, n := sealOrderEncoding(len(file)-i, func(j int) (*sealrollup.Record, []byte) { return file[i+j].Record, file[i+j].Value }, spec.Source.Seq != 0)
			next = i + n
			if err = w.SetOrderEncoding(orders); err != nil {
				return v2part.Descriptor{}, err
			}
		}
		// Keys are sorted, so each routed shard occurs once. Decode only at
		// shard boundaries; archive records need no extra name/route hashing.
		if len(shards) == 0 || !bytes.HasPrefix(kv.Key, prefix) {
			key, err := v2part.Decode(kv.Key)
			if err != nil {
				return v2part.Descriptor{}, err
			}
			prefix, err = v2part.PartitionPrefixForGroup(key.Group, key.VShard, key.Partition)
			if err != nil {
				return v2part.Descriptor{}, err
			}
			shards = append(shards, key.VShard)
		}
		if kv.Record != nil {
			err = w.SetRecordEncoded(kv.Key, *kv.Record)
		} else {
			err = w.SetEncoded(kv.Key, kv.Value)
		}
		if err != nil {
			return v2part.Descriptor{}, err
		}
	}
	d, err := w.Close()
	if err != nil {
		return v2part.Descriptor{}, err
	}
	d.VShards = shards
	return d, d.Validate()
}

// sealOrderEncoding is the original writer-side selector, retained as the
// byte oracle independently of the planner's carried choice.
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

// decodedPlannedKV is the logical tuple used by the independent key oracle.
type decodedPlannedKV struct {
	name   v2part.ID
	record *sealrollup.Record
	value  []byte
	vshard uint16
	rank   uint32
}

func (s plannedSegment) decoded() iter.Seq[decodedPlannedKV] {
	return func(yield func(decodedPlannedKV) bool) {
		for _, kv := range s.tuples {
			record, value := s.payload(kv)
			var name v2part.ID
			if len(s.names) != 0 {
				name = s.name(kv)
			}
			if !yield(decodedPlannedKV{name: name, record: record, value: value, vshard: kv.vshard, rank: kv.rank}) {
				return
			}
		}
	}
}

// testPlannedSegment builds hand-written or mutated tuples for writer tests.
func testPlannedSegment(tuples []decodedPlannedKV) plannedSegment {
	out := plannedSegment{tuples: make([]plannedKV, 0, len(tuples))}
	for _, kv := range tuples {
		tuple := plannedKV{name: uint32(len(out.names)), rank: kv.rank, vshard: kv.vshard}
		out.names = append(out.names, kv.name)
		if kv.record != nil {
			tuple.offset = len(out.records)
			out.records = append(out.records, *kv.record)
		} else {
			tuple.offset = len(out.arena)
			out.arena = append(out.arena, kv.value...)
			tuple.end = len(out.arena)
		}
		out.tuples = append(out.tuples, tuple)
	}
	for first := 0; first < len(tuples); {
		orders, n := sealOrderEncoding(len(tuples)-first, func(i int) (*sealrollup.Record, []byte) {
			kv := tuples[first+i]
			return kv.record, kv.value
		}, true)
		out.tuples[first].summary = orders == v2part.SummaryOrders
		first += n
	}
	return out
}
