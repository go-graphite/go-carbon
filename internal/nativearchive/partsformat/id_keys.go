package partsformat

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
)

var idMagic = []byte{'G', 'C', 'I', 2}

const (
	IDKeyTail      = 5
	IDArchiveLimit = 255
	idKeySize      = 43
)

// encodeID uses the GCI2 layout: group, vshard, partition, part, local ID,
// archive byte, and unsigned 32-bit slot. The envelope uses archive byte 255.
func encodeID(k Key) ([]byte, error) {
	if k.Metric != "" || k.Ordinal != 0 || k.BlockStart < 0 || k.BlockStart > math.MaxUint32 {
		return nil, errors.New("name, slot or ordinal does not fit an ID-keyed part")
	}
	a := byte(IDArchiveLimit)
	if k.Archive != math.MaxUint32 {
		if k.Archive >= IDArchiveLimit {
			return nil, errors.New("archive does not fit an ID-keyed part")
		}
		a = byte(k.Archive)
	}
	prefix, err := PartitionPrefixForGroup(k.Group, k.VShard, k.Partition)
	if err != nil {
		return nil, err
	}
	copy(prefix, idMagic)
	prefix = append(prefix, k.Part[:]...)
	prefix = binary.BigEndian.AppendUint32(prefix, k.Local)
	return binary.BigEndian.AppendUint32(append(prefix, a), uint32(k.BlockStart)), nil
}

// DecodeKey decodes the name-keyed GCP3 and dictionary-keyed GCI2 formats.
// A GCI2 key has ByID set and carries its scoped ID in Local.
func DecodeKey(b []byte) (Key, error) {
	if !bytes.HasPrefix(b, idMagic) {
		return Decode(b)
	}
	if len(b) < idKeySize {
		return Key{}, errors.New("invalid ID-keyed part length")
	}
	n := binary.BigEndian.Uint32(b[4:8])
	if n > MaxNameBytes || int(n) != len(b)-idKeySize {
		return Key{}, errors.New("invalid ID-keyed placement group length")
	}
	k := Key{Group: Group(b[8 : 8+n]), ByID: true}
	tail := b[8+n:]
	k.VShard = binary.BigEndian.Uint16(tail)
	if k.VShard >= VirtualShards {
		return Key{}, errors.New("virtual shard out of range")
	}
	k.Partition = int64(binary.BigEndian.Uint64(tail[2:]) ^ (1 << 63))
	copy(k.Part[:], tail[10:26])
	k.Local = binary.BigEndian.Uint32(tail[26:])
	k.Archive = uint32(tail[30])
	if k.Archive == IDArchiveLimit {
		k.Archive = math.MaxUint32
	}
	k.BlockStart = int64(binary.BigEndian.Uint32(tail[31:]))
	return k, nil
}
