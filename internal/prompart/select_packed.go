package prompart

import (
	"context"
	"encoding/binary"
	"math"
	"unsafe"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/prom"
	"google.golang.org/protobuf/encoding/protowire"
)

// packSelectFloats packs the merged samples into the v1 column layout. The
// buffer belongs to the response and is independent of the merge scratch.
func packSelectFloats(ctx context.Context, points []sample) (*prom.SelectSampleBlock, error) {
	if len(points) < 2 || len(points) > promwire.MaxSelectFrame/8 {
		return nil, nil
	}
	var previous int64
	var deltas int
	for i, p := range points {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if p.Histogram != nil || p.StartTimestamp != 0 {
			return nil, nil
		}
		deltas += protowire.SizeVarint(protowire.EncodeZigZag(p.Timestamp - previous))
		previous = p.Timestamp
	}
	size := deltas + 8*len(points)
	if size > promwire.MaxSelectFrame {
		return nil, promwire.ErrSelectFrameSize
	}
	if err := selectmem.From(ctx).Charge(ctx, int64(size)+int64(unsafe.Sizeof(prom.SelectSampleBlock{}))); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	block := &prom.SelectSampleBlock{TimestampDeltas: buf[:0:deltas], Values: buf[deltas:]}
	previous = 0
	for i, p := range points {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		block.TimestampDeltas = protowire.AppendVarint(block.TimestampDeltas, protowire.EncodeZigZag(p.Timestamp-previous))
		binary.LittleEndian.PutUint64(block.Values[8*i:], math.Float64bits(p.Value))
		previous = p.Timestamp
	}
	return block, nil
}
