// Package promcodec encodes and decodes the Prometheus scalar frames used by
// prompart.
package promcodec

import (
	"errors"

	"github.com/go-graphite/go-carbon/points"
)

type Point = points.Point

var errInvalidChunk = errors.New("invalid Prometheus scalar frame")

// Encode uses the original exact scalar encoder. Input must be a sorted run.
func Encode(ps []Point, codec uint8) ([]byte, error) {
	if len(ps) == 0 || len(ps) > promRunSamples {
		return nil, errInvalidChunk
	}
	for i, p := range ps {
		if i > 0 && p.Timestamp <= ps[i-1].Timestamp {
			return nil, errInvalidChunk
		}
	}
	// Packed and decimal timestamps start at a nonnegative millisecond.
	// Gorilla stores the full signed timestamp and can also represent pre-epoch data.
	if ps[0].Timestamp < 0 {
		codec = PromGorilla
	}
	return encodePromFloatRun(ps, codec), nil
}

const MaxSamples = promRunSamples

func SampleCount(data []byte) (int, error) {
	if len(data) < 4 || data[0] != 1 || int(data[3])+1 > MaxSamples {
		return 0, errInvalidChunk
	}
	return int(data[3]) + 1, nil
}

func Decode(data []byte) ([]Point, error) { return DecodeInto(data, nil) }

func DecodeInto(data []byte, dst []Point) ([]Point, error) {
	return decodePromFloatRunInto(data, dst)
}
