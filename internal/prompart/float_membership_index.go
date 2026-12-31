package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

const ownerMembershipFile = "membership.bin"
const ownerMembershipMagic = "GCPMEM01"

// Up to the prediction point, a scalar chunk in one aligned range cannot
// reach any cut criterion. Even the worst-case XOR encoding fits in 1 KiB.
const ownerSingleChunkSamples = ownerChunkSamples / 4
const ownerScalarLate = 1 << 7

type ownerChunkBounds struct {
	first, last int64
}

type ownerMembershipIndex struct {
	short  []byte // Uncut scalar sample count, with a flag if this row also has scalar late arrivals.
	chunks map[int][]ownerChunkBounds

	chunkRows []ownerChunkRow
	bounds    []ownerChunkBounds
}

func (m *ownerMembershipIndex) chunkBounds(row int) []ownerChunkBounds {
	if m.chunkRows == nil {
		return m.chunks[row]
	}
	i := sort.Search(len(m.chunkRows), func(i int) bool {
		return int(m.chunkRows[i].row) >= row
	})
	if i == len(m.chunkRows) || int(m.chunkRows[i].row) != row {
		return nil
	}
	var start uint32
	if i != 0 {
		start = m.chunkRows[i-1].boundsEnd
	}
	return m.bounds[start:m.chunkRows[i].boundsEnd]
}

func ownerShortRow(count int, row run) byte {
	if count > ownerSingleChunkSamples || row.MaxMS >= ownerChunkLimit(row.MinMS) ||
		ownerChunkRangeStart(row.MinMS) != ownerChunkRangeStart(row.MaxMS) {
		return 0
	}
	return byte(count)
}

func (m *ownerMembershipIndex) add(ctx context.Context, ordinal int, row run, samples []sample, scalar bool, late prom.LateSamples) error {
	if !late.Empty() {
		// Different sample encodings can split an out-of-order chunk.
		// The fallback still handles that combination from the samples.
		if !scalar {
			return nil
		}
		var small [4]uint64
		excluded := ownerLateMask(small[:], len(samples))
		for t := range late.Timestamps() {
			i := sort.Search(len(samples), func(i int) bool { return samples[i].Timestamp >= t })
			if i == len(samples) || samples[i].Timestamp != t {
				return nil
			}
			markOwnerLate(excluded, samples, i, t)
		}
		m.short[ordinal] = ownerScalarLate
		var scratch [ownerSingleChunkSamples]sample
		inOrder := scratch[:0]
		for i, point := range samples {
			if !ownerLateAt(excluded, i) {
				inOrder = append(inOrder, point)
			}
		}
		samples = inOrder
		if len(samples) == 0 {
			return nil
		}
		row.MinMS, row.MaxMS = samples[0].Timestamp, samples[len(samples)-1].Timestamp
	}
	if scalar {
		if short := ownerShortRow(len(samples), row); short != 0 {
			m.short[ordinal] |= short
			if !late.Empty() {
				m.addChunks(ordinal, []ownerChunkBounds{{row.MinMS, row.MaxMS}})
			}
			return nil
		}
	}
	for i := 1; i < len(samples); i++ {
		if samples[i-1].Timestamp == samples[i].Timestamp {
			samples = compactIntakeTyped(slices.Clone(samples))
			break
		}
	}
	var bounds []ownerChunkBounds
	for len(samples) != 0 {
		start := ownerChunkRangeStart(samples[0].Timestamp)
		n := sort.Search(len(samples), func(i int) bool { return ownerChunkRangeStart(samples[i].Timestamp) > start })
		_, err := visitOwnerInOrderChunks(ctx, samples[:n], func(meta chunks.Meta) bool {
			first, last := meta.MinTime, meta.MaxTime
			bounds = append(bounds, ownerChunkBounds{first, last})
			return false
		})
		if err != nil {
			return err
		}
		samples = samples[n:]
	}
	m.addChunks(ordinal, bounds)
	return nil
}

// A timestamp classified as late excludes all of its occurrences from the
// in-order stream. The late stream itself still retains its original order.
func ownerLateMask(scratch []uint64, count int) []uint64 {
	words := (count + 63) / 64
	if words <= len(scratch) {
		return scratch[:words]
	}
	return make([]uint64, words)
}

func markOwnerLate(mask []uint64, samples []sample, start int, timestamp int64) {
	for i := start; i < len(samples) && samples[i].Timestamp == timestamp; i++ {
		mask[i/64] |= 1 << (i % 64)
	}
}

func ownerLateAt(mask []uint64, i int) bool {
	return mask[i/64]&(1<<(i%64)) != 0
}

func (m *ownerMembershipIndex) addChunks(ordinal int, bounds []ownerChunkBounds) {
	if m.chunks == nil {
		m.chunks = make(map[int][]ownerChunkBounds)
	}
	m.chunks[ordinal] = bounds
}

func (m *ownerMembershipIndex) write(root *os.Root) (blob, error) {
	raw := append([]byte(ownerMembershipMagic), m.short...)
	for _, i := range slices.Sorted(maps.Keys(m.chunks)) {
		bounds := m.chunks[i]
		raw = binary.AppendUvarint(raw, uint64(i))
		raw = binary.AppendUvarint(raw, uint64(len(bounds)))
		for _, chunk := range bounds {
			raw = binary.AppendVarint(raw, chunk.first)
			raw = binary.AppendUvarint(raw, uint64(chunk.last)-uint64(chunk.first))
		}
	}
	ref := blob{Name: ownerMembershipFile, Bytes: uint64(len(raw)), SHA256: sha256.Sum256(raw)}
	f, err := root.OpenFile(ref.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return blob{}, err
	}
	if _, err = f.Write(raw); err == nil {
		err = filesync.File(f)
	}
	return ref, errors.Join(err, f.Close())
}

func readOwnerMembership(ctx context.Context, root *os.Root, d partDescriptor, ref blob) (*ownerMembershipIndex, error) {
	invalid := errors.New("invalid float seal membership index")
	if ref.Name != ownerMembershipFile || ref.Bytes >= math.MaxInt || ref.Bytes < uint64(len(ownerMembershipMagic)) ||
		d.SourceRows > ref.Bytes-uint64(len(ownerMembershipMagic)) {
		return nil, invalid
	}
	f, err := root.Open(ref.Name)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(indexContextReader{ctx, f}, int64(ref.Bytes)+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	return parseOwnerMembership(d, ref, raw)
}

func parseOwnerMembership(d partDescriptor, ref blob, raw []byte) (*ownerMembershipIndex, error) {
	invalid := errors.New("invalid float seal membership index")
	if len(raw) < len(ownerMembershipMagic) || d.SourceRows > uint64(len(raw)-len(ownerMembershipMagic)) || uint64(len(raw)) != ref.Bytes || string(raw[:len(ownerMembershipMagic)]) != ownerMembershipMagic || sha256.Sum256(raw) != ref.SHA256 {
		return nil, invalid
	}
	start, end := len(ownerMembershipMagic), len(ownerMembershipMagic)+int(d.SourceRows)
	m := &ownerMembershipIndex{short: slices.Clip(raw[start:end])}
	for _, n := range m.short {
		if n&^ownerScalarLate > ownerSingleChunkSamples {
			return nil, invalid
		}
	}
	raw = raw[end:]
	lastRow := -1
	for len(raw) != 0 {
		row, n := binary.Uvarint(raw)
		if n <= 0 || row >= d.SourceRows || int(row) <= lastRow || m.short[row] != 0 && m.short[row]&ownerScalarLate == 0 {
			return nil, invalid
		}
		raw, lastRow = raw[n:], int(row)
		count, n := binary.Uvarint(raw)
		if n <= 0 || count == 0 || count > uint64((len(raw)-n)/2) {
			return nil, invalid
		}
		raw = raw[n:]
		bounds := make([]ownerChunkBounds, 0, int(count))
		for range count {
			first, n := binary.Varint(raw)
			if n <= 0 {
				return nil, invalid
			}
			raw = raw[n:]
			span, n := binary.Uvarint(raw)
			last := int64(uint64(first) + span)
			if n <= 0 || first > last || first < d.SourceBounds.MinTime || last >= d.SourceBounds.MaxTime ||
				(len(bounds) != 0 && first <= bounds[len(bounds)-1].last) {
				return nil, invalid
			}
			raw = raw[n:]
			bounds = append(bounds, ownerChunkBounds{first, last})
		}
		if m.short[row]&^ownerScalarLate != 0 && len(bounds) != 1 {
			return nil, invalid
		}
		m.addChunks(lastRow, bounds)
	}
	return m, nil
}
