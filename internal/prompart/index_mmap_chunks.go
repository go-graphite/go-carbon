package prompart

import (
	"bytes"
	"context"
	"os"
	"sort"

	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const (
	imageChunkSize = 16
	// A common one-chunk row can use its run's bounds directly. An empty
	// record without this bit is a row whose chunks are all deleted.
	imageChunkUsesRun = uint32(1 << 31)
	imageChunkEndMask = imageChunkUsesRun - 1
)

func (m *mappedIndex) validateChunks(i int, r run, previousEnd uint32) (uint32, bool) {
	entry := imageOrder.Uint32(m.chunkEnds[i*4:])
	end := entry & imageChunkEndMask
	if end < previousEnd || end%imageChunkSize != 0 || uint64(end) > uint64(len(m.chunkBounds)) ||
		(entry&imageChunkUsesRun != 0 && end != previousEnd) {
		return 0, false
	}
	var last int64
	for b := m.chunkBounds[previousEnd:end]; len(b) != 0; b = b[imageChunkSize:] {
		start, finish := int64(imageOrder.Uint64(b)), int64(imageOrder.Uint64(b[8:]))
		if start < r.MinMS || finish > r.MaxMS || start > finish ||
			(len(b) != int(end-previousEnd) && start <= last) {
			return 0, false
		}
		last = finish
	}
	return end, true
}

func (m *mappedIndex) hasChunk(i int, window sourceWindow) bool {
	if m.packedRuns.count != 0 {
		return m.packedChunkOverlaps(i, window)
	}
	if imageOrder.Uint32(m.chunkEnds[i*4:])&imageChunkUsesRun != 0 {
		// visitMatchingRows has already checked the run's bounds.
		return true
	}
	b := sectionRecord(m.chunkEnds, m.chunkBounds, i, imageChunkEndMask)
	n := len(b) / imageChunkSize
	at := sort.Search(n, func(j int) bool { return int64(imageOrder.Uint64(b[j*imageChunkSize+8:])) >= window.start })
	return at < n && int64(imageOrder.Uint64(b[at*imageChunkSize:])) <= window.end
}

// Older sealed source indexes have only aggregate run times. Read the
// checked chunk headers once to derive the live bounds for the sidecar.
func buildImageChunkBounds(ctx context.Context, p *sealedPart, root *os.Root, bounds *imageSection) ([]uint32, error) {
	var scratch [imageChunkSize]byte
	ends := make([]uint32, 0, len(p.runs))
	err := visitImageSourceRuns(ctx, p, func(_ int, sealed *sourceRun) error {
		if len(sealed.chunks) == 1 && len(sealed.deleted) == 0 {
			ends = append(ends, bounds.size|imageChunkUsesRun)
			return nil
		}
		for _, chunk := range sealed.chunks {
			if (tombstones.Interval{Mint: chunk.MinTime, Maxt: chunk.MaxTime}).IsSubrange(sealed.deleted) {
				continue
			}
			imageOrder.PutUint64(scratch[:], uint64(chunk.MinTime))
			imageOrder.PutUint64(scratch[8:], uint64(chunk.MaxTime))
			if err := bounds.append(root, scratch[:]); err != nil {
				return err
			}
		}
		ends = append(ends, bounds.size)
		return nil
	})
	return ends, err
}

func visitImageSourceRuns(ctx context.Context, p *sealedPart, visit func(int, *sourceRun) error) error {
	data := partFrameCursor{ctx: ctx, part: p}
	defer data.close()
	var buf bytes.Buffer
	var source sourceChunkReader
	var sealed sourceRun
	for i, r := range p.runs {
		if err := readSealedSourceRun(&data, r, &buf, &source, &sealed, false, nil); err != nil {
			return err
		}
		if err := visit(i, &sealed); err != nil {
			return err
		}
	}
	return ctx.Err()
}
