package v2core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/partsrun"
)

const l0Magic = "GCL0\x01"

var l0CRC = crc32.MakeTable(crc32.Castagnoli)
var errL0Corrupt = errors.New("corrupt native L0 segment")

// A segment contains sorted archive runs. Each run carries the committed
// partition, part, shard and local ID, archive, a partsrun sample payload and
// slot/correction words. The catalog also binds the complete file by SHA-256.
func (e *Engine) encodeL0(ctx context.Context, runs []pendingRun) ([]byte, error) {
	out := []byte(l0Magic + e.packed.header.DictionarySHA256)
	out = binary.AppendUvarint(out, uint64(len(runs)))
	var scratch []byte
	var workspace partsrun.Workspace
	for _, run := range runs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		k := run.key
		_, shard, local := UnpackID(k.id)
		out = binary.AppendVarint(out, k.partition)
		out = append(out, k.part[:]...)
		out = binary.AppendUvarint(out, uint64(local)<<12|uint64(shard))
		out = binary.AppendUvarint(out, uint64(k.archive))
		samples, err := partsrun.AppendWithWorkspace(scratch[:0], run.samples[0].Time, len(run.samples),
			func(i int) partsrun.Sample { return run.samples[i].Sample }, &workspace)
		if err != nil {
			return nil, err
		}
		scratch = samples
		out = binary.AppendUvarint(out, uint64(len(samples)))
		out = append(out, samples...)
		for _, sample := range run.samples {
			word := uint64(sample.slot) << 1
			if sample.correction {
				word |= 1
			}
			out = binary.AppendUvarint(out, word)
		}
		if len(out)+4 > maxL0SegmentBytes {
			return nil, errL0Limit
		}
	}
	return binary.LittleEndian.AppendUint32(out, crc32.Checksum(out, l0CRC)), nil
}

type l0Decoder struct {
	data []byte
	bad  bool
}

func (d *l0Decoder) take(n int) []byte {
	if n < 0 || n > len(d.data) {
		d.bad = true
		return nil
	}
	b := d.data[:n]
	d.data = d.data[n:]
	return b
}

func (d *l0Decoder) unsigned() uint64 {
	v, n := binary.Uvarint(d.data)
	if n <= 0 {
		d.bad = true
		return 0
	}
	d.data = d.data[n:]
	return v
}

func (d *l0Decoder) signed() int64 {
	v, n := binary.Varint(d.data)
	if n <= 0 {
		d.bad = true
		return 0
	}
	d.data = d.data[n:]
	return v
}

func (e *Engine) decodeL0(ctx context.Context, image []byte, segment *l0Segment) error {
	expected := segment.Rows
	prefix := l0Magic + e.packed.header.DictionarySHA256
	if len(image) < len(prefix)+4 || !bytes.HasPrefix(image, []byte(prefix)) {
		return errL0Corrupt
	}
	body := image[:len(image)-4]
	if crc32.Checksum(body, l0CRC) != binary.LittleEndian.Uint32(image[len(body):]) {
		return errL0Corrupt
	}
	d := l0Decoder{data: body[len(prefix):]}
	n := d.unsigned()
	if d.bad || n == 0 || n > uint64(expected) {
		return errL0Corrupt
	}
	var last pendingRunKey
	var work partsrun.Workspace
	ordinals := make(map[v2part.Scope]int)
	for i := uint64(0); i < n; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		k := pendingRunKey{partition: d.signed()}
		copy(k.part[:], d.take(len(k.part)))
		wire, archive := d.unsigned(), d.unsigned()
		size := d.unsigned()
		if d.bad || wire>>12 > math.MaxUint32 || archive >= partsformat.IDArchiveLimit || size > uint64(len(d.data)) {
			return errL0Corrupt
		}
		k.id = packID(uint16(wire&(partsformat.VirtualShards-1)), uint32(wire>>12))
		k.archive = uint32(archive)
		if i > 0 && comparePendingRun(last, k) >= 0 {
			return errL0Corrupt
		}
		last = k
		payload := d.take(int(size))
		h, err := partsrun.Inspect(payload, expected)
		if err != nil || h.Count == 0 {
			return errors.Join(errL0Corrupt, err)
		}
		expected -= h.Count
		policy, scope, err := e.pendingScope(k)
		if err != nil {
			return err
		}
		ordinal, exists := ordinals[scope]
		if !exists {
			ordinal = len(segment.scopes)
			ordinals[scope] = ordinal
			segment.scopes = append(segment.scopes, scope)
		}
		_, folded := slices.BinarySearch(segment.Folded, ordinal)
		var lastSlot uint32
		if err := partsrun.VisitWithWorkspace(payload, h.Count, func(sample partsrun.Sample) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			word := d.unsigned()
			if d.bad || word>>1 > math.MaxUint32 || uint32(word>>1) < lastSlot {
				return errL0Corrupt
			}
			lastSlot = uint32(word >> 1)
			p := pendingSample{slot: lastSlot, correction: word&1 != 0, Sample: sample}
			if err := validatePendingSample(k.partition, policy, p); err != nil {
				return err
			}
			if folded {
				return nil
			}
			return e.pending.add(scope, k, p)
		}, &work); err != nil {
			return errors.Join(errL0Corrupt, err)
		}
	}
	if d.bad || len(d.data) != 0 || expected != 0 || len(segment.Folded) >= len(segment.scopes) ||
		len(segment.Folded) > 0 && segment.Folded[len(segment.Folded)-1] >= len(segment.scopes) {
		return errL0Corrupt
	}
	return nil
}
