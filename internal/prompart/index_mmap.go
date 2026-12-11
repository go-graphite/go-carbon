package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

const imageRunSize = 32

type mappedIndex struct {
	runs, tupleEnds, tupleIDs, symbolEnds, symbols []byte
	metrics, postings, chunkEnds, chunkBounds      []byte
	release                                        func() error
}

func (m *mappedIndex) close() error {
	if m == nil || m.release == nil {
		return nil
	}
	err := m.release()
	*m = mappedIndex{}
	return err
}

func openMappedIndex(ctx context.Context, images *os.Root, digest v2part.Digest, desc partDescriptor) (*mappedIndex, error) {
	file, raw, release, err := mapIndexFile(images, indexImageName(digest))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	m, err := checkMappedIndex(ctx, file, raw, digest, desc)
	if err != nil {
		return nil, errors.Join(err, release())
	}
	m.release = release
	return m, nil
}

func checkMappedIndex(ctx context.Context, file *os.File, raw []byte, digest v2part.Digest, desc partDescriptor) (*mappedIndex, error) {
	sections, err := parseIndexSections(raw, digest)
	if err != nil {
		return nil, err
	}
	if err := verifyImageHash(ctx, file, int64(len(raw)), v2part.Digest(raw[indexImageHeader-sha256.Size:indexImageHeader])); err != nil {
		return nil, err
	}
	m := mappedIndex{
		runs: sections[imageRuns], tupleEnds: sections[imageTupleEnds], tupleIDs: sections[imageTupleIDs],
		symbolEnds: sections[imageSymbolEnds], symbols: sections[imageSymbols], metrics: sections[imageMetrics],
		postings: sections[imagePostings], chunkEnds: sections[imageChunkEnds], chunkBounds: sections[imageChunkBounds],
	}
	if err := m.validate(ctx, desc); err != nil {
		return nil, err
	}
	return &m, nil
}

func (m *mappedIndex) runAt(i int) run {
	b := m.runs[i*imageRunSize:][:imageRunSize]
	return run{
		Offset: imageOrder.Uint64(b), Bytes: imageOrder.Uint64(b[8:]),
		MinMS: int64(imageOrder.Uint64(b[16:])), MaxMS: int64(imageOrder.Uint64(b[24:])),
	}
}

func (m *mappedIndex) validate(ctx context.Context, desc partDescriptor) error {
	if desc.Version != localSourceVersion || uint64(len(m.runs)/imageRunSize) != desc.SourceRows ||
		uint64(len(m.tupleEnds)/4) != desc.SourceRows || uint64(len(m.chunkEnds)/4) != desc.SourceRows {
		return errIndexImage
	}
	if err := m.validateSymbols(ctx); err != nil {
		return err
	}
	if err := m.validatePostings(ctx); err != nil {
		return err
	}
	offset := uint64(len(sourceDataMagic))
	var tupleEnd, chunkEnd uint32
	var previous []byte
	for i := range len(m.runs) / imageRunSize {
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
		if nextTuple < tupleEnd || nextTuple%8 != 0 || uint64(nextTuple) > uint64(len(m.tupleIDs)) || nextTuple-tupleEnd > maxTupleImageBytes {
			return errIndexImage
		}
		tuple := m.tupleIDs[tupleEnd:nextTuple]
		if !m.validTuple(tuple) || i > 0 && m.compareTuples(previous, tuple) >= 0 {
			return errIndexImage
		}
		tupleEnd, previous = nextTuple, tuple
		var ok bool
		chunkEnd, ok = m.validateChunks(i, r, chunkEnd)
		if !ok {
			return errIndexImage
		}
	}
	if offset != desc.DataRawBytes || uint64(tupleEnd) != uint64(len(m.tupleIDs)) || uint64(chunkEnd) != uint64(len(m.chunkBounds)) {
		return errIndexImage
	}
	return ctx.Err()
}
