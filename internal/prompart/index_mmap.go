package prompart

import (
	"context"
	"math"
)

type mappedIndex struct {
	runs, tupleEnds, tupleIDs, symbolEnds, symbols []byte
	metrics, postings, chunkEnds, chunkBounds      []byte
	pairNames, pairs, pairPostings, pairValueOrder []byte
	tupleIDBytes                                   int
	groupedTuples                                  bool
	packedRuns                                     imagePackedRuns
	packedChunks                                   imagePackedChunks
	release                                        func() error
	releaseLabels                                  func() error
	rowReader                                      *indexRowReader
	rowLabels                                      []mappedLabelSlot
}

func (m *mappedIndex) close() error {
	if m == nil || m.release == nil {
		return nil
	}
	err := m.release()
	*m = mappedIndex{}
	return err
}

func indexFromSections(sections [imageSections][]byte, magic string) *mappedIndex {
	idBytes := 4
	if compactIndexImage(magic) {
		idBytes = 3
	}
	return &mappedIndex{
		tupleIDBytes: idBytes, groupedTuples: groupedIndexImage(magic),
		runs: sections[imageRuns], tupleEnds: sections[imageTupleEnds], tupleIDs: sections[imageTupleIDs],
		symbolEnds: sections[imageSymbolEnds], symbols: sections[imageSymbols], metrics: sections[imageMetrics],
		postings: sections[imagePostings], chunkEnds: sections[imageChunkEnds], chunkBounds: sections[imageChunkBounds],
		pairNames: sections[imagePairNames], pairs: sections[imagePairs], pairPostings: sections[imagePairPostings],
		pairValueOrder: sections[imagePairValueOrder],
	}
}

// The descriptor supplies the time base, row count and final run end.
func (m *mappedIndex) initPackedLayout(desc partDescriptor) bool {
	bounds := desc.SourceBounds
	if !desc.isSource() || desc.SourceRows == 0 || desc.SourceRows > math.MaxInt ||
		bounds.MinTime >= bounds.MaxTime || uint64(bounds.MaxTime)-uint64(bounds.MinTime) > imageDayMS {
		return false
	}
	groups := (desc.SourceRows + imageRestartRows - 1) / imageRestartRows
	if groups > uint64(len(m.runs)/imageRunGroupSize) {
		return false
	}
	directory := int(groups) * imageRunGroupSize
	m.packedRuns = imagePackedRuns{
		groups: m.runs[:directory], records: m.runs[directory:],
		base: bounds.MinTime, count: int(desc.SourceRows), rawEnd: desc.DataRawBytes,
	}
	packed, ok := splitImagePackedChunks(m.chunkEnds, m.chunkBounds, int(groups))
	m.packedChunks = packed
	return ok
}

func (m *mappedIndex) validate(ctx context.Context, desc partDescriptor) error {
	if !desc.isSource() || uint64(m.rowCount()) != desc.SourceRows {
		return errIndexImage
	}
	packed := m.packedRuns.count != 0
	if packed {
		if !m.packedRuns.valid(ctx, uint64(len(desc.dataMagic()))) || !m.packedChunks.valid(ctx, m.rowCount()) {
			if err := ctx.Err(); err != nil {
				return err
			}
			return errIndexImage
		}
	} else if uint64(len(m.chunkEnds)/4) != desc.SourceRows {
		return errIndexImage
	}
	if !m.validTupleLayout(ctx) {
		if err := ctx.Err(); err != nil {
			return err
		}
		return errIndexImage
	}
	if err := m.validateSymbols(ctx); err != nil {
		return err
	}
	if err := m.validatePostings(ctx); err != nil {
		return err
	}
	pairRows, err := m.validatePairPostings(ctx)
	if err != nil {
		return err
	}
	var tuplePairs uint64
	offset := uint64(len(desc.dataMagic()))
	var chunkEnd uint32
	var previous imageTuple
	for i := range m.rowCount() {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		r := m.runAt(i)
		if r.Offset != offset || r.Bytes == 0 || r.Bytes > math.MaxInt || r.Bytes > desc.DataRawBytes-offset ||
			r.MinMS < desc.SourceBounds.MinTime || r.MinMS > r.MaxMS || r.MaxMS >= desc.SourceBounds.MaxTime {
			return errIndexImage
		}
		offset += r.Bytes
		tuple := m.tuple(i)
		covered, valid := m.validateTuple(tuple)
		if !valid || i > 0 && m.compareTuples(previous, tuple) >= 0 {
			return errIndexImage
		}
		tuplePairs += covered
		previous = tuple
		if packed {
			if !m.validatePackedChunks(i, r) {
				return errIndexImage
			}
		} else {
			var ok bool
			chunkEnd, ok = m.validateChunks(i, r, chunkEnd)
			if !ok {
				return errIndexImage
			}
		}
	}
	if tuplePairs != pairRows || offset != desc.DataRawBytes || !packed && uint64(chunkEnd) != uint64(len(m.chunkBounds)) {
		return errIndexImage
	}
	return ctx.Err()
}
