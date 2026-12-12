package prompart

import (
	"context"
	"math"
)

type mappedIndex struct {
	runs, tupleEnds, tupleIDs, symbolEnds, symbols []byte
	metrics, postings, chunkEnds, chunkBounds      []byte
	pairNames, pairs, pairPostings, pairValueOrder []byte
	tupleIDBytes, tuplePairBytes                   int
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

func indexFromSections(sections [imageSections][]byte, compact bool) *mappedIndex {
	idBytes := 4
	if compact {
		idBytes = 3
	}
	return &mappedIndex{
		tupleIDBytes: idBytes, tuplePairBytes: 2 * idBytes,
		runs: sections[imageRuns], tupleEnds: sections[imageTupleEnds], tupleIDs: sections[imageTupleIDs],
		symbolEnds: sections[imageSymbolEnds], symbols: sections[imageSymbols], metrics: sections[imageMetrics],
		postings: sections[imagePostings], chunkEnds: sections[imageChunkEnds], chunkBounds: sections[imageChunkBounds],
		pairNames: sections[imagePairNames], pairs: sections[imagePairs], pairPostings: sections[imagePairPostings],
		pairValueOrder: sections[imagePairValueOrder],
	}
}

func (m *mappedIndex) validate(ctx context.Context, desc partDescriptor) error {
	if !desc.isSource() || uint64(m.rowCount()) != desc.SourceRows ||
		uint64(len(m.tupleEnds)/4) != desc.SourceRows || uint64(len(m.chunkEnds)/4) != desc.SourceRows {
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
	var tupleEnd, chunkEnd uint32
	var previous []byte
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
		nextTuple := imageOrder.Uint32(m.tupleEnds[i*4:])
		if nextTuple < tupleEnd || nextTuple%uint32(m.tuplePairBytes) != 0 || uint64(nextTuple) > uint64(len(m.tupleIDs)) || nextTuple-tupleEnd > uint32(maxTupleImagePairs*m.tuplePairBytes) {
			return errIndexImage
		}
		tuple := m.tupleIDs[tupleEnd:nextTuple]
		covered, valid := m.validateTuple(tuple)
		if !valid || i > 0 && m.compareTuples(previous, tuple) >= 0 {
			return errIndexImage
		}
		tuplePairs += covered
		tupleEnd, previous = nextTuple, tuple
		var ok bool
		chunkEnd, ok = m.validateChunks(i, r, chunkEnd)
		if !ok {
			return errIndexImage
		}
	}
	if tuplePairs != pairRows || offset != desc.DataRawBytes || uint64(tupleEnd) != uint64(len(m.tupleIDs)) || uint64(chunkEnd) != uint64(len(m.chunkBounds)) {
		return errIndexImage
	}
	return ctx.Err()
}
