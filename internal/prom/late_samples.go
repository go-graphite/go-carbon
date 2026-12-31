package prom

import (
	"encoding/binary"
	"errors"
	"iter"
)

// LateSamples stores the timestamps of out-of-order arrivals as signed delta
// varints. Arrival order and repeats determine the owner's logical chunks.
type LateSamples struct {
	deltas []byte
	last   int64
}

func NewLateSamples(times []int64) (s LateSamples) {
	for _, timestamp := range times {
		s.Append(timestamp)
	}
	return s
}

// DecodeLateSamples takes ownership of a row's encoded deltas.
func DecodeLateSamples(data []byte) (LateSamples, error) {
	s := LateSamples{deltas: data[:len(data):len(data)]}
	for len(data) != 0 {
		delta, n := binary.Varint(data)
		if n <= 0 {
			return LateSamples{}, errors.New("invalid late timestamp delta")
		}
		s.last += delta
		data = data[n:]
	}
	return s, nil
}

// Encoded returns the signed timestamp deltas. The caller must not modify them.
func (s LateSamples) Encoded() []byte {
	return s.deltas
}

func (s LateSamples) Empty() bool {
	return len(s.deltas) == 0
}

func (s *LateSamples) Append(timestamp int64) {
	s.deltas = binary.AppendVarint(s.deltas, timestamp-s.last)
	s.last = timestamp
}

// Extend appends another arrival sequence without decoding its interior.
func (s *LateSamples) Extend(other LateSamples) {
	if other.Empty() {
		return
	}
	first, n := binary.Varint(other.deltas)
	s.deltas = binary.AppendVarint(s.deltas, first-s.last)
	s.deltas = append(s.deltas, other.deltas[n:]...)
	s.last = other.last
}

func (s LateSamples) Timestamps() iter.Seq[int64] {
	return func(yield func(int64) bool) {
		var timestamp int64
		for data := s.deltas; len(data) != 0; {
			delta, n := binary.Varint(data)
			timestamp += delta
			if !yield(timestamp) {
				return
			}
			data = data[n:]
		}
	}
}
