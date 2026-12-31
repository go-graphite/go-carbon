package v2core

import (
	"bytes"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type graphiteScope struct {
	shard     uint16
	partition int64
}

// OpenIntakeRoot returns an independent handle to the root held by the writer.
// The caller must close the handle before releasing the writer lock.
func (w *Writer) OpenIntakeRoot() (*os.Root, error) {
	if w.owner == nil {
		return nil, os.ErrClosed
	}
	return w.owner.root.OpenRoot(".")
}

// GraphiteResolver resolves plaintext names to the finest archive of the
// writer's pinned catalog. The caller must serialize its use with Apply and
// Close. A false result means the packed root lacks a name or matching scope,
// or the timestamp falls outside the native sample format.
func (w *Writer) GraphiteResolver() func(string, int64, uint64, uint64) (v2part.Row, bool, error) {
	e := w.owner
	scopes := make(map[graphiteScope]v2part.PartID)
	for s := range e.byScope {
		if s.Group != e.packed.header.Group {
			continue
		}
		key := graphiteScope{s.VShard, s.Partition}
		if old, ok := scopes[key]; !ok || bytes.Compare(s.Part[:], old[:]) < 0 {
			scopes[key] = s.Part
		}
	}
	return func(name string, timestamp int64, bits, order uint64) (v2part.Row, bool, error) {
		if w.owner == nil || timestamp <= 0 || timestamp > math.MaxUint32 {
			return v2part.Row{}, false, nil
		}
		id, ok := e.packed.byName[name]
		if !ok {
			return v2part.Row{}, false, nil
		}
		policy := e.packed.byID[id]
		a := policy.config.Archives[0]
		timestamp -= timestamp % a.Step
		if timestamp == 0 {
			return v2part.Row{}, false, nil
		}
		_, shard, _ := UnpackID(id)
		partition := v2part.MonthPartition(timestamp)
		part, ok := scopes[graphiteScope{shard, partition}]
		if !ok {
			part, ok = scopes[graphiteScope{v2part.GroupVShard, partition}]
		}
		if !ok {
			return v2part.Row{}, false, nil
		}
		k := v2part.Key{Group: policy.Group, VShard: shard, Partition: partition, Part: part,
			Metric: v2part.ID(name), BlockStart: timestamp / a.Step % a.Count}
		if _, _, err := e.pendingScope(pendingRunKey{partition: partition, part: part, id: id}); err != nil {
			return v2part.Row{}, false, err
		}
		key, err := partsformat.Encode(k)
		if err != nil {
			return v2part.Row{}, false, err
		}
		var value [26]byte
		sealrollup.PutRecord(&value, sealrollup.Sample{Time: timestamp, Bits: bits}, order, true)
		return v2part.Row{Key: key, Value: value[:]}, true, nil
	}
}
