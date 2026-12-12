package v2convert

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const singletonEncoding = "core-rollup-v1"

func snapshotPolicy(snapshot chunkstore.Snapshot) (sealrollup.Config, error) {
	m := snapshot.Metadata
	if m.ID == 0 || m.Revision == 0 || len(m.Retentions) == 0 || len(m.Retentions) != len(snapshot.Archives) {
		return sealrollup.Config{}, errors.New("incomplete native snapshot metadata")
	}
	c := sealrollup.Config{
		Method: sealrollup.Method(m.AggregationMethod), XFilesFactor: m.XFilesFactor,
		Archives: make([]sealrollup.Archive, len(m.Retentions)),
	}
	for i, r := range m.Retentions {
		if r != snapshot.Archives[i].Retention {
			return sealrollup.Config{}, fmt.Errorf("invalid retention for archive %d", i)
		}
		c.Archives[i] = sealrollup.Archive{Step: int64(r.Step), Count: int64(r.Count)}
	}
	return c, c.Validate()
}

func evaluateRollups(snapshot chunkstore.Snapshot, config sealrollup.Config, fence int64) (chunkstore.Snapshot, error) {
	source := make([][]sealrollup.Sample, len(snapshot.Archives))
	for i, archive := range snapshot.Archives {
		source[i] = make([]sealrollup.Sample, len(archive.Points))
		for j, p := range archive.Points {
			source[i][j] = sealrollup.Sample{Time: p.Timestamp, Bits: math.Float64bits(p.Value)}
		}
	}
	sealed, err := sealrollup.Seal(config, fence, source)
	if err != nil {
		return chunkstore.Snapshot{}, err
	}
	snapshot.Archives = make([]chunkstore.Archive, len(sealed))
	for i, points := range sealed {
		snapshot.Archives[i].Retention = snapshot.Metadata.Retentions[i]
		dst := make([]chunkstore.Point, len(points))
		for j, p := range points {
			dst[j] = chunkstore.Point{Timestamp: p.Time, Value: math.Float64frombits(p.Bits)}
		}
		snapshot.Archives[i].Points = dst
	}
	return snapshot, nil
}

func metadataValue(m chunkstore.Metadata, order uint64, group v2part.Group, newest int64, config sealrollup.Config) ([]byte, error) {
	name := m.Name
	var raw []byte
	if !utf8.ValidString(name) {
		name, raw = "", []byte(name)
	}
	policy, err := json.Marshal(struct {
		Name      string
		Group     v2part.Group
		Config    sealrollup.Config
		NameBytes []byte `json:",omitempty"`
	}{name, group, config, raw})
	if err != nil {
		return nil, err
	}
	// Full RUM3 envelope. Reset order, baseline fence and the retired closure
	// watermark are all zero in an offline materialization.
	b := []byte{'R', 'U', 'M', 3, 3, 0}
	for _, n := range []uint64{m.ID, order, uint64(newest), uint64(m.LastUpdate.UnixNano()), m.Revision, 0, 0, 0} {
		b = binary.BigEndian.AppendUint64(b, n)
	}
	digest := sealrollup.PolicyDigest(config)
	b = append(b, digest[:]...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(policy)))
	return append(b, policy...), nil
}

func monthPartition(timestamp int64) int64 {
	y, m, _ := time.Unix(timestamp, 0).UTC().Date()
	return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC).Unix()
}

type partRows struct {
	rows     []v2part.Row
	coverage v2part.Coverage
	policies map[v2part.Digest][]byte
}

type materializer struct {
	plan      Plan
	parts     map[v2part.Scope]*partRows
	remaining int64
	policies  map[string][]byte
}

func (m *materializer) add(k v2part.Key, value []byte, timestamp, clock int64) (*partRows, error) {
	encoded, err := partsformat.Encode(k)
	if err != nil {
		return nil, err
	}
	// Charge the row's slice headers as well as key and value storage.
	cost := int64(48) + int64(len(encoded)) + int64(len(value))
	if cost > m.remaining {
		return nil, errors.New("conversion exceeds the materialized row byte limit")
	}
	m.remaining -= cost
	scope := v2part.Scope{Group: k.Group, VShard: k.VShard, Partition: k.Partition, Part: k.Part}
	part := m.parts[scope]
	if part == nil {
		part = &partRows{
			coverage: v2part.Coverage{MinClock: clock, MinTime: timestamp, MaxTime: timestamp},
			policies: make(map[v2part.Digest][]byte),
		}
		m.parts[scope] = part
	}
	part.rows = append(part.rows, v2part.Row{Key: encoded, Value: value})
	part.coverage.MinClock = min(part.coverage.MinClock, clock)
	part.coverage.MinTime = min(part.coverage.MinTime, timestamp)
	part.coverage.MaxTime = max(part.coverage.MaxTime, timestamp)
	return part, nil
}

// addSnapshot materializes native or evaluated slots. Each occupied month
// receives the metric policy envelope.
func (m *materializer) addSnapshot(snapshot chunkstore.Snapshot) error {
	config, err := snapshotPolicy(snapshot)
	if err != nil {
		return err
	}
	if m.plan.RollupPolicy == ClassicClosed {
		snapshot, err = evaluateRollups(snapshot, config, m.plan.Now)
		if err != nil {
			return err
		}
	}
	meta := snapshot.Metadata
	k := v2part.Key{Group: m.plan.Group, Part: m.plan.Part, Metric: v2part.ID(meta.Name)}
	k.VShard = partsformat.Route(k.Metric)
	clock := max(int64(0), meta.LastUpdate.UnixNano()/1e9)
	partitions := make(map[int64]bool)
	var newest int64
	for index, a := range snapshot.Archives {
		k.Archive = uint32(index)
		r := config.Archives[index]
		seen := make(map[int64]bool, len(a.Points))
		for _, point := range a.Points {
			t := point.Timestamp
			if t <= 0 || t > math.MaxUint32 || t%r.Step != 0 {
				return fmt.Errorf("invalid timestamp in archive %d", index)
			}
			k.BlockStart = (t / r.Step) % r.Count
			if seen[k.BlockStart] {
				return fmt.Errorf("unresolved ring-slot versions in archive %d", index)
			}
			seen[k.BlockStart] = true
			k.Partition = monthPartition(t)
			partitions[k.Partition] = true
			newest = max(newest, t)
			if _, err := m.add(k, sealrollup.EncodeRecord(sealrollup.Sample{Time: t, Bits: math.Float64bits(point.Value)}, m.plan.Order), t, clock); err != nil {
				return err
			}
		}
	}
	definition, err := json.Marshal(config)
	if err != nil {
		return err
	}
	if m.policies != nil {
		if len(config.Archives) > partsformat.IDArchiveLimit {
			return errors.New("retention policy has too many archives for packed keys")
		}
		m.remaining -= int64(len(definition))
		if m.remaining < 0 {
			return errors.New("conversion exceeds the materialized row byte limit with policies")
		}
		m.policies[meta.Name] = definition
	}
	digest := sha256.Sum256(definition)
	value, err := metadataValue(meta, m.plan.Order, m.plan.Group, newest, config)
	if err != nil {
		return err
	}
	partitions[monthPartition(newest)] = true // carries policy for empty metrics too
	k.Archive, k.BlockStart = v2part.MetadataArchive, 0
	for p := range partitions {
		k.Partition = p
		part, err := m.add(k, value, newest, clock)
		if err != nil {
			return err
		}
		if _, ok := part.policies[digest]; !ok {
			part.policies[digest] = definition
			for i := range config.Archives {
				part.coverage.Policies = append(part.coverage.Policies, v2part.ArchivePolicy{
					Archive: uint32(i), Digest: digest, Definition: definition,
				})
			}
		}
	}
	return nil
}
