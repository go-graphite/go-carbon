//go:build !cgo

package prompart

import "github.com/klauspost/compress/zstd"

type floatIndexEncoder struct {
	zstd *zstd.Encoder
}

func (e *floatIndexEncoder) encode(dst, src []byte) ([]byte, error) {
	if e.zstd == nil {
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
		e.zstd = encoder
	}
	return e.zstd.EncodeAll(src, dst), nil
}
