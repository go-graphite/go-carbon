//go:build cgo

package prompart

import (
	"slices"

	"github.com/DataDog/zstd"
)

type floatIndexEncoder struct{}

func (*floatIndexEncoder) encode(dst, src []byte) ([]byte, error) {
	// Reserve the frame after the magic so the C encoder writes into the
	// existing buffer. The bytes are still a standard Zstandard frame.
	dst = slices.Grow(dst, zstd.CompressBound(len(src)))
	frame, err := zstd.CompressLevel(dst[len(dst):], src, zstd.BestSpeed)
	return dst[:len(dst)+len(frame)], err
}
