package inputlog

import (
	"encoding/binary"
	"errors"
)

// Version 1 stores absolute arrivals in a zstd skippable frame. The ordinary
// input-log payload CRC covers the metadata in both versions.
const arrivalMagic = 0x184d2a50

func appendArrivalFrame(dst, ages []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, arrivalMagic)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(ages)+12))
	dst = append(dst, "AGE1"...)
	dst = append(dst, ages...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(ages)+12))
	return append(dst, "AGE!"...)
}

func arrivalFrame(payload []byte, scratch []int64) ([]int64, error) {
	if len(payload) < 20 || string(payload[len(payload)-4:]) != "AGE!" {
		return nil, nil
	}
	n := int(binary.LittleEndian.Uint32(payload[len(payload)-8:]))
	if n < 12 || n > len(payload)-8 {
		return nil, errors.New("invalid arrival frame length")
	}
	start := len(payload) - n - 8
	if binary.LittleEndian.Uint32(payload[start:]) != arrivalMagic || int(binary.LittleEndian.Uint32(payload[start+4:])) != n || string(payload[start+8:start+12]) != "AGE1" {
		return nil, errors.New("invalid arrival frame")
	}
	raw := payload[start+12 : len(payload)-8]
	if len(raw) == 0 {
		return nil, nil
	}
	ages := scratch[:0]
	for len(raw) > 0 {
		at, k := binary.Varint(raw)
		if k <= 0 {
			return nil, errors.New("invalid arrival timestamp")
		}
		ages = append(ages, at)
		raw = raw[k:]
	}
	return ages, nil
}

// Version 2 appends a sparse column after the zstd point frame, followed by
// its uint32 little-endian length. Each entry is a uvarint count of skipped
// metric groups followed by a signed varint delta in nanoseconds. An omitted
// group has a zero delta. Predict from the metric's previous arrival in this
// segment, or the preceding group's arrival in this frame for a new metric
// (zero for the first group). Addition and subtraction wrap at 64 bits.
func appendArrivalDeltas(dst, deltas []byte) []byte {
	dst = append(dst, deltas...)
	return binary.LittleEndian.AppendUint32(dst, uint32(len(deltas)))
}

func splitArrivalDeltas(payload []byte) (compressed, deltas []byte, err error) {
	if len(payload) < 4 {
		return nil, nil, errFrame
	}
	end := len(payload) - 4
	n := binary.LittleEndian.Uint32(payload[end:])
	if uint64(n) > uint64(end) {
		return nil, nil, errFrame
	}
	start := end - int(n)
	return payload[:start], payload[start:end], nil
}
