package v2core

import (
	"encoding/binary"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// The view holds at most one candidate for each exact packed key. Segment
// order is catalog commit order and breaks ties between identical ranks.
type pendingView map[v2part.Scope]map[string][26]byte

func (v pendingView) add(scope v2part.Scope, run pendingRunKey, p pendingSample) error {
	rows := v[scope]
	if rows == nil {
		rows = make(map[string][26]byte)
		v[scope] = rows
	}
	return addPendingSample(rows, scope, run, p)
}

func addPendingSample(rows map[string][26]byte, scope v2part.Scope, run pendingRunKey, p pendingSample) error {
	_, shard, local := UnpackID(run.id)
	k, err := partsformat.Encode(v2part.Key{
		Group: scope.Group, VShard: shard, Partition: scope.Partition, Part: scope.Part,
		Local: local, ByID: true, Archive: run.archive, BlockStart: int64(p.slot),
	})
	if err != nil {
		return err
	}
	key := string(k)
	if old, exists := rows[key]; exists && !pendingWins(p, old) {
		return nil
	}
	var value [26]byte
	sealrollup.PutRecord(&value, sealrollup.Sample{Time: p.Time, Bits: p.Bits}, p.Sequence, p.correction)
	rows[key] = value
	return nil
}

func pendingWins(p pendingSample, old [26]byte) bool {
	time := int64(binary.BigEndian.Uint64(old[2:10]))
	if p.Time != time {
		return p.Time > time
	}
	correction := old[1] == 1
	if p.correction != correction {
		return p.correction
	}
	return p.Sequence > binary.BigEndian.Uint64(old[18:])
}
