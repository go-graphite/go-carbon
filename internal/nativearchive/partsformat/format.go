// Package partsformat defines the portable GCP3 key header.
package partsformat

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
)

const VirtualShards = 4096
const MaxNameBytes = 1 << 20

var magic = []byte{'G', 'C', 'P', 3}

var routingTable = crc32.MakeTable(crc32.Castagnoli)

// ID is the exact normalized canonical name, not a host-local catalogue ordinal
// or a truncated hash. Equal IDs therefore mean equal bytes on every replica.
// Names cost more uncompressed key bytes; SST prefix compression amortizes that
// cost. Compact IDs require an independently proved collision/catalogue protocol.
type ID string

// Group is the exact portable placement label persisted by the name catalogue.
// It is not a hash or a host-local ordinal. Empty is reserved for legacy tests.
type Group string

func groupPrefix(group Group) ([]byte, error) {
	if len(group) > MaxNameBytes {
		return nil, errors.New("placement group too long")
	}
	lower := make([]byte, 8+len(group))
	copy(lower, magic)
	binary.BigEndian.PutUint32(lower[4:8], uint32(len(group)))
	copy(lower[8:], group)
	return lower, nil
}

func Route(id ID) uint16 {
	return RouteBytes([]byte(id))
}

// RouteBytes is Route over encoded name bytes.
func RouteBytes(name []byte) uint16 {
	return uint16(crc32.Checksum(name, routingTable) & (VirtualShards - 1))
}

// PartID must be globally unique across all writers, restarts and shard moves.
// A UUID generated once per immutable part is suitable. Local counters alone
// are unsafe: newly assigned owners would overwrite keys copied from peers.
type PartID [16]byte

// Keys sort by ownership, time partition, immutable part, then metric/archive/block.
// Part identity precedes metric identity so separate SSTs have disjoint ranges
// and can be ingested together atomically without rewriting their keys.
type Key struct {
	Group      Group
	VShard     uint16
	Partition  int64
	Metric     ID
	Archive    uint32
	BlockStart int64
	Part       PartID
	Ordinal    uint32
	ByID       bool
	Local      uint32
}

// PartitionPrefixForGroup encodes the placement and time partition fields.
func PartitionPrefixForGroup(group Group, vshard uint16, partition int64) ([]byte, error) {
	if vshard >= VirtualShards {
		return nil, errors.New("virtual shard out of range")
	}
	prefix, err := groupPrefix(group)
	if err != nil {
		return nil, err
	}
	prefix = binary.BigEndian.AppendUint16(prefix, vshard)
	return binary.BigEndian.AppendUint64(prefix, uint64(partition)^(1<<63)), nil
}

func Encode(k Key) ([]byte, error) {
	if k.ByID {
		return encodeID(k)
	}
	if k.Local != 0 {
		return nil, errors.New("name-keyed part carries a dictionary ID")
	}
	if len(k.Metric) == 0 || len(k.Metric) > MaxNameBytes {
		return nil, errors.New("invalid canonical name length")
	}
	if Route(k.Metric) != k.VShard {
		return nil, errors.New("metric routes to another virtual shard")
	}
	prefix, err := PartitionPrefixForGroup(k.Group, k.VShard, k.Partition)
	if err != nil {
		return nil, err
	}
	b := make([]byte, len(prefix)+36+len(k.Metric))
	copy(b, prefix)
	pos := len(prefix)
	copy(b[pos:pos+16], k.Part[:])
	pos += 16
	binary.BigEndian.PutUint32(b[pos:], uint32(len(k.Metric)))
	pos += 4
	copy(b[pos:], k.Metric)
	pos += len(k.Metric)
	binary.BigEndian.PutUint32(b[pos:], k.Archive)
	pos += 4
	binary.BigEndian.PutUint64(b[pos:], uint64(k.BlockStart)^(1<<63))
	pos += 8
	binary.BigEndian.PutUint32(b[pos:], k.Ordinal)
	return b, nil
}

// Decode validates and decodes a GCP3 key.
func Decode(b []byte) (Key, error) {
	k, name, err := decodeName(b)
	if err != nil {
		return Key{}, err
	}
	k.Metric = ID(name)
	return k, nil
}

// decodeName returns the borrowed name separately from the other fields.
func decodeName(b []byte) (Key, []byte, error) {
	var k Key
	if len(b) < 54 || !bytes.Equal(b[:4], magic) {
		return k, nil, errors.New("invalid part key header")
	}
	gn32 := binary.BigEndian.Uint32(b[4:8])
	if gn32 > MaxNameBytes {
		return k, nil, errors.New("invalid placement group length")
	}
	gn := int(gn32)
	if gn > len(b)-54 {
		return k, nil, errors.New("invalid placement group length")
	}
	k.Group = Group(b[8 : 8+gn])
	pos := 8 + gn
	k.VShard = binary.BigEndian.Uint16(b[pos : pos+2])
	pos += 2
	k.Partition = int64(binary.BigEndian.Uint64(b[pos:pos+8]) ^ (1 << 63))
	pos += 8
	copy(k.Part[:], b[pos:pos+16])
	pos += 16
	n32 := binary.BigEndian.Uint32(b[pos : pos+4])
	pos += 4
	if n32 == 0 || n32 > MaxNameBytes {
		return Key{}, nil, errors.New("invalid part key length")
	}
	n := int(n32)
	if len(b) != 54+gn+n {
		return Key{}, nil, errors.New("invalid part key length")
	}
	name := b[pos : pos+n : pos+n]
	pos += n
	k.Archive = binary.BigEndian.Uint32(b[pos:])
	pos += 4
	k.BlockStart = int64(binary.BigEndian.Uint64(b[pos:]) ^ (1 << 63))
	pos += 8
	k.Ordinal = binary.BigEndian.Uint32(b[pos:])
	if k.VShard >= VirtualShards || RouteBytes(name) != k.VShard {
		return Key{}, nil, errors.New("invalid part key routing")
	}
	return k, name, nil
}
