package whisperio

import (
	"sync"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// Each attempt owns its scratch until Whisper closes and all writes have been
// encoded. The overlay and store only receive copies of the encoded bytes.
var continuationUpdateScratchPool = sync.Pool{
	New: func() any { return new(continuationUpdateScratch) },
}

type continuationUpdateScratch struct {
	buffer        continuationPointBuffer
	blocks        [8]*[8]store.PointBlock
	blocksUsed    int
	manifests     [2]continuationFileData // main and OOO sidecar
	manifestsUsed int
	pointValues   []whisper.TimeSeriesPoint
	pointPtrs     []*whisper.TimeSeriesPoint
}

// pointBlock reserves storage for a block its caller will overwrite in full.
// The storage stays valid for the rest of the attempt, even after eviction
// from the read cache.
func (s *continuationUpdateScratch) pointBlock() *store.PointBlock {
	if s == nil || s.blocksUsed == len(s.blocks)*len(s.blocks[0]) {
		return new(store.PointBlock)
	}
	slab, index := s.blocksUsed/len(s.blocks[0]), s.blocksUsed%len(s.blocks[0])
	if s.blocks[slab] == nil {
		s.blocks[slab] = new([8]store.PointBlock)
	}
	s.blocksUsed++
	return &s.blocks[slab][index]
}

func (s *continuationUpdateScratch) emptyPointBlock() *store.PointBlock {
	block := s.pointBlock()
	*block = store.PointBlock{}
	return block
}

func (s *continuationUpdateScratch) manifest() *continuationFileData {
	if s == nil || s.manifestsUsed == len(s.manifests) {
		return new(continuationFileData)
	}
	d := &s.manifests[s.manifestsUsed]
	s.manifestsUsed++
	return d
}

func (s *continuationUpdateScratch) inputBuffers(n int) ([]*whisper.TimeSeriesPoint, []whisper.TimeSeriesPoint) {
	if s == nil {
		return make([]*whisper.TimeSeriesPoint, 0, n), nil
	}
	if n > 1024 {
		return make([]*whisper.TimeSeriesPoint, 0, n), make([]whisper.TimeSeriesPoint, n)
	}
	if cap(s.pointValues) < n {
		s.pointValues = make([]whisper.TimeSeriesPoint, n)
		s.pointPtrs = make([]*whisper.TimeSeriesPoint, n)
	}
	return s.pointPtrs[:0], s.pointValues[:n]
}

func (s *continuationUpdateScratch) release() {
	b := &s.buffer
	clear(b.blocks)
	clear(b.reads)
	*b = continuationPointBuffer{blocks: b.blocks, reads: b.reads}
	s.blocksUsed = 0
	for i := range s.manifestsUsed {
		d := &s.manifests[i]
		layout := whisper.StorageFileLayout{Archives: d.layout.Archives[:0]}
		pages := d.pages
		if len(pages) > 4096 {
			pages = nil
		} else {
			clear(pages)
		}
		var header []byte
		if d.headerPaged && cap(d.header) <= 16<<10 {
			header = d.header[:0]
		}
		*d = continuationFileData{layout: layout, pages: pages, header: header}
	}
	s.manifestsUsed = 0
	clear(s.pointPtrs)
	continuationUpdateScratchPool.Put(s)
}
