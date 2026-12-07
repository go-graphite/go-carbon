package chunkstore

import (
	"errors"
	"io"
)

// The staged and direct importers bind the same stream records to immutable
// range ordinals and retain the same source-side omission evidence.
type nativeCombineStream struct {
	*TransferStream
	store         *Store
	candidates    []byte
	positions     map[string]int
	seen          []bool
	metadataBytes int64
}

func (s *Store) newNativeCombineStream(input io.Reader, request NativeRange) (*nativeCombineStream, error) {
	stream, err := NewTransferStream(input)
	if err != nil {
		return nil, err
	}
	if !SameNativeWindow(stream.Window, request.Window) {
		return nil, ErrFormat
	}
	stream.metricLimit = nativeMetricBytes
	if request.Candidates != nil && len(request.Candidates) != (len(request.Names)+7)/8 {
		return nil, ErrFormat
	}
	positions := make(map[string]int, len(request.Names))
	expected := 0
	for i, name := range request.Names {
		positions[name] = i
		if request.Candidates == nil || nativeBit(request.Candidates, i) {
			expected++
		}
	}
	if stream.Count != expected {
		return nil, errors.New("native combine stream differs from plan range")
	}
	return &nativeCombineStream{TransferStream: stream, store: s, candidates: request.Candidates, positions: positions, seen: make([]bool, len(request.Names))}, nil
}

func (s *nativeCombineStream) next(receipt *NativeReceipt) (TransferMetric, int, bool, error) {
	record, err := s.Next()
	if err != nil {
		return record, 0, false, err
	}
	s.metadataBytes += nativeMetadataSize(record.Config)
	for _, skip := range record.WindowSkipped {
		s.metadataBytes += int64(32 + len(skip.Reason))
	}
	if s.metadataBytes > nativeRangeMetadataBytes {
		return record, 0, false, ErrTransferLimit
	}
	position, ok := s.positions[record.Config.Name]
	if !ok || s.seen[position] || record.Version.Name != record.Config.Name || s.candidates != nil && !nativeBit(s.candidates, position) {
		return record, 0, false, ErrFormat
	}
	s.seen[position] = true
	for _, skip := range record.WindowSkipped {
		skip.Ordinal = position
		receipt.WindowSkipped = append(receipt.WindowSkipped, skip)
	}
	if record.Version.ID == 0 && record.Version.Generation == 0 && record.Version.Revision == 0 && len(record.Keys) == 0 && len(record.Config.Retentions) == 0 {
		return record, position, false, nil
	}
	if record.NativeSkip != nil {
		if err := validateNativeSkipRecord(record); err != nil {
			return record, position, false, err
		}
		skip := *record.NativeSkip
		skip.Ordinal = position
		receipt.Skipped = append(receipt.Skipped, skip)
		return record, position, false, nil
	}
	if err := s.store.validateNativeCombineRecord(record); err != nil {
		var skip *NativeSkip
		if !errors.As(err, &skip) {
			return record, position, false, err
		}
		skip.Ordinal = position
		receipt.Skipped = append(receipt.Skipped, *skip)
		return record, position, false, nil
	}
	return record, position, true, nil
}
