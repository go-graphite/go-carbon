package prompart

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/filesync"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// The image is a local derivative of a sealed source part. The descriptor
// digest binds both canonical files. The payload hash includes the section
// directory. All integers use little endian, including on 32-bit hosts.
const (
	indexImageMagic        = "GCPMAPS1"
	indexPairImageMagic    = "GCPMAPS2"
	indexCompactImageMagic = "GCPMAPS3"
	indexValueImageMagic   = "GCPMAPS4"
	indexGroupedImageMagic = "GCPMAPS5"
	indexPackedImageMagic  = "GCPMAPS6"
	indexImageHeader       = len(indexImageMagic) + 2*sha256.Size
)

const (
	imageRuns = iota
	imageTupleIDs
	imageMetrics
	imagePostings
	imageChunkBounds
	imageTupleEnds
	imageSymbolEnds
	imageChunkEnds
	imageSymbols
	imagePairNames
	imagePairs
	imagePairPostings
	imagePairValueOrder
	imageSections
)

const (
	imageDirectorySize     = imagePairNames * 8
	imagePairDirectorySize = (imagePairValueOrder - imagePairNames) * 8
)

var (
	imageOrder    = binary.LittleEndian
	errIndexImage = errors.New("invalid sealed index image")
	imageStrides  = [imageSections]uint64{imageRunSize, 8, 8, rowRangeBytes, imageChunkSize, 4, 4, 4, 1, imagePairNameBytes, imagePairBytes, 4}
)

func parseIndexSections(raw []byte, digest v2part.Digest) ([imageSections][]byte, error) {
	var sections [imageSections][]byte
	if len(raw) < indexImageHeader+imageDirectorySize ||
		v2part.Digest(raw[len(indexImageMagic):indexImageHeader-sha256.Size]) != digest {
		return sections, errIndexImage
	}
	magic := string(raw[:len(indexImageMagic)])
	if magic != indexImageMagic && magic != indexPairImageMagic && magic != indexCompactImageMagic && magic != indexValueImageMagic && !groupedIndexImage(magic) {
		return sections, errIndexImage
	}
	directory := raw[indexImageHeader : indexImageHeader+imageDirectorySize]
	body := raw[indexImageHeader+imageDirectorySize:]
	for i, stride := range imageStrides[:imagePairValueOrder] {
		if i == imageTupleIDs {
			switch {
			case groupedIndexImage(magic):
				stride = 1
			case compactIndexImage(magic):
				stride = 6
			}
		}
		if magic == indexPackedImageMagic && (i == imageRuns || i == imageChunkBounds) {
			stride = 1
		}
		if i == imagePairNames {
			if magic == indexImageMagic {
				break
			}
			if len(body) < imagePairDirectorySize {
				return sections, errIndexImage
			}
			directory, body = body[:imagePairDirectorySize], body[imagePairDirectorySize:]
		}
		n := imageOrder.Uint64(directory)
		if n > uint64(len(body)) || n > math.MaxUint32 || n%stride != 0 {
			return sections, errIndexImage
		}
		sections[i], body = body[:n:n], body[n:]
		directory = directory[8:]
	}
	if magic == indexValueImageMagic || groupedIndexImage(magic) {
		n := len(sections[imagePairs]) / imagePairBytes
		if n == 0 || len(body) != n*4 {
			return sections, errIndexImage
		}
		sections[imagePairValueOrder] = body
		return sections, nil
	}
	if len(body) != 0 {
		return sections, errIndexImage
	}
	return sections, nil
}

func compactIndexImage(magic string) bool {
	return magic == indexCompactImageMagic || magic == indexValueImageMagic || groupedIndexImage(magic)
}

func groupedIndexImage(magic string) bool {
	return magic == indexGroupedImageMagic || magic == indexPackedImageMagic
}

// Read through the pinned descriptor so hashing need not fault the serving
// mapping into this process. Callers independently check the expected size.
func hashIndexBytes(ctx context.Context, r io.Reader) (v2part.Digest, int64, error) {
	h := sha256.New()
	n, err := io.CopyBuffer(h, indexContextReader{ctx, r}, make([]byte, partIOBuffer))
	return v2part.Digest(h.Sum(nil)), n, err
}

type indexContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r indexContextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(b)
}

func verifyCanonicalIndex(ctx context.Context, p *partInput) error {
	sum, n, err := hashIndexBytes(ctx, io.NewSectionReader(p.f, 0, int64(p.ref.Bytes)+1))
	if err != nil {
		return err
	}
	if n != int64(p.ref.Bytes) || sum != p.ref.SHA256 {
		return fmt.Errorf("sealed %s digest or length mismatch", p.ref.Name)
	}
	return nil
}

func verifyImageHash(ctx context.Context, f *os.File, size int64, want v2part.Digest) error {
	const start = int64(indexImageHeader)
	sum, n, err := hashIndexBytes(ctx, io.NewSectionReader(f, start, size-start+1))
	if err != nil {
		return err
	}
	if n != size-start || sum != want {
		return errIndexImage
	}
	return nil
}

// PrepareIndexImages writes optional index images alongside one another in
// an existing output directory. It accepts a sealed inventory or import
// root and processes one verified part at a time.
func PrepareIndexImages(ctx context.Context, inventory, output string) (int, error) {
	images, err := os.OpenRoot(output)
	if err != nil {
		return 0, err
	}
	defer images.Close()
	var count int
	err = visitSealedInventories(ctx, inventory, func(root *os.Root, m importedInventory) error {
		for _, entry := range m.Parts {
			if err := prepareIndexImage(ctx, root, m, entry, images); err != nil {
				return fmt.Errorf("prepare index image for %s: %w", entry.name(), err)
			}
			count++
		}
		return nil
	})
	return count, err
}

func prepareIndexImage(ctx context.Context, root *os.Root, m importedInventory, entry inventoryPart, images *os.Root) (err error) {
	digest, err := entry.digest()
	if err != nil {
		return err
	}
	p, err := openSealedPart(ctx, root, m, entry, true, localIndexCache{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, p.data.Close()) }()
	return buildPartIndexImage(ctx, images, digest, &p)
}

func buildPartIndexImage(ctx context.Context, images *os.Root, digest v2part.Digest, p *sealedPart) error {
	return writeIndexImage(ctx, images, digest, p, true)
}

func writeIndexImage(ctx context.Context, root *os.Root, digest v2part.Digest, p *sealedPart, pack bool) (err error) {
	q := p.index.(*queryIndex) // This open uses the decoded compact index.
	runs := p.runs
	pairs, err := buildImagePairs(ctx, q)
	if err != nil {
		return err
	}
	metricNames := slices.Sorted(maps.Keys(q.metrics))
	metricIDs := make(map[string]uint32, len(q.metrics))
	var symbolsBytes, postingsCount uint64
	for id, text := range q.symbols {
		symbolsBytes += uint64(len(text))
		if _, ok := q.metrics[text]; ok {
			metricIDs[text] = uint32(id)
		}
	}
	symbols := q.symbols
	// A tuple can omit __name__. The decoded index keeps a posting for
	// these rows under the empty metric name even if it wasn't interned.
	if _, missingName := q.metrics[""]; missingName {
		if _, interned := metricIDs[""]; !interned {
			metricIDs[""] = uint32(len(symbols))
			symbols = append(symbols, "")
		}
	}
	for _, spans := range q.metrics {
		postingsCount += uint64(len(spans))
	}
	// All tuple entries are symbol IDs. Most parts fit two IDs in six bytes.
	// Keep the full-width form available for unusually large dictionaries.
	idBytes := uint32(4)
	if len(symbols) <= 1<<24 {
		idBytes = 3
	}
	sizes := [imageSections]uint64{
		imageRuns:     uint64(len(runs)) * imageRunSize,
		imageTupleIDs: uint64(len(q.pairs)) * uint64(idBytes),
		imageMetrics:  uint64(len(metricNames)) * 8,
		imagePostings: postingsCount * rowRangeBytes,

		imageTupleEnds:  uint64(len(runs)) * 4,
		imageSymbolEnds: uint64(len(symbols)) * 4,

		imageSymbols: symbolsBytes,
	}
	var tupleGroups, tupleGroupEnds imageSection
	defer func() { err = errors.Join(err, tupleGroups.close(), tupleGroupEnds.close()) }()
	var grouped bool
	if idBytes == 3 && len(pairs.entries) != 0 {
		grouped, err = buildImageTupleGroups(ctx, root, q, &tupleGroups, &tupleGroupEnds)
		if err != nil {
			return err
		}
		if grouped {
			sizes[imageTupleIDs] = uint64(tupleGroups.size)
			sizes[imageTupleEnds] = uint64(tupleGroupEnds.size)
		}
	}
	var packedRuns imagePackedRunBuilder
	var packedChunks imagePackedChunkBuilder
	defer func() {
		err = errors.Join(err, packedRuns.groups.close(), packedRuns.records.close(),
			packedChunks.groups.close(), packedChunks.ends.close(), packedChunks.refs.close(), packedChunks.bounds.close())
	}()
	packed := false
	bounds := p.desc.SourceBounds
	if pack && grouped && len(runs) != 0 && uint64(bounds.MaxTime)-uint64(bounds.MinTime) <= imageDayMS {
		if err := packedRuns.build(ctx, root, runs, bounds.MinTime); err != nil {
			return err
		}
		if err := packedChunks.build(ctx, root, p); err != nil {
			return err
		}
		// The packed run fields already save space even if every chunk
		// record is empty. Compare against the actual dense byte count.
		denseSize := uint64(len(runs))*(imageRunSize+4) + packedChunks.denseBytes
		packed = packedRuns.size()+packedChunks.size() < denseSize
	}

	var chunks imageSection
	defer func() { err = errors.Join(err, chunks.close()) }()
	var chunkEnds []uint32
	if packed {
		sizes[imageRuns] = packedRuns.size()
		sizes[imageChunkBounds] = uint64(packedChunks.bounds.size)
		sizes[imageChunkEnds] = packedChunks.directorySize()
	} else {
		chunkEnds, err = buildImageChunkBounds(ctx, p, root, &chunks)
		if err != nil {
			return err
		}
		sizes[imageChunkBounds] = uint64(chunks.size)
		sizes[imageChunkEnds] = uint64(len(chunkEnds)) * 4
	}
	var directory [imageDirectorySize]byte
	for i, n := range sizes[:imagePairNames] {
		if n > math.MaxUint32 {
			return errIndexImage
		}
		imageOrder.PutUint64(directory[i*8:], n)
	}

	name := ".index-image-" + rand.Text()
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(name)
	defer func() {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}()
	if _, err := f.Seek(int64(indexImageHeader), io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	w := indexImageWriter{out: bufio.NewWriterSize(io.MultiWriter(indexContextWriter{ctx, f}, h), partIOBuffer)}
	w.write(directory[:])
	if packed {
		w.copy(packedRuns.groups.read())
		w.copy(packedRuns.records.read())
	} else {
		for _, r := range runs {
			w.u64(r.Offset)
			w.u64(r.Bytes)
			w.u64(uint64(r.MinMS))
			w.u64(uint64(r.MaxMS))
		}
	}
	if grouped {
		w.copy(tupleGroups.read())
	} else {
		for _, id := range q.pairs {
			if idBytes == 3 {
				w.u24(id)
			} else {
				w.u32(id)
			}
		}
	}
	var offset uint32
	for _, name := range metricNames {
		offset += uint32(len(q.metrics[name])) * rowRangeBytes
		w.u32(metricIDs[name])
		w.u32(offset)
	}
	for _, name := range metricNames {
		for _, span := range q.metrics[name] {
			w.u32(span.start)
			w.u32(span.end)
		}
	}
	if packed {
		w.copy(packedChunks.bounds.read())
	} else {
		w.copy(chunks.read())
	}
	if grouped {
		w.copy(tupleGroupEnds.read())
	} else {
		for _, ends := range q.offsets[1:] {
			w.u32(ends * idBytes)
		}
	}
	offset = 0
	for _, symbol := range symbols {
		offset += uint32(len(symbol))
		w.u32(offset)
	}
	if packed {
		w.copy(packedChunks.groups.read())
		w.copy(packedChunks.ends.read())
		w.copy(packedChunks.refs.read())
	} else {
		for _, end := range chunkEnds {
			w.u32(end)
		}
	}
	if w.err != nil {
		return w.err
	}
	for _, text := range symbols {
		if _, err := w.out.WriteString(text); err != nil {
			return err
		}
	}
	magic := indexImageMagic
	if idBytes == 3 {
		magic = indexCompactImageMagic
		pairs.write(&w)
		if len(pairs.entries) != 0 {
			magic = indexValueImageMagic
			switch {
			case packed:
				magic = indexPackedImageMagic
			case grouped:
				magic = indexGroupedImageMagic
			}
			pairs.writeValueOrder(&w, q.symbols)
		}
	} else if len(pairs.entries) != 0 {
		magic = indexPairImageMagic
		pairs.write(&w)
	}
	if w.err != nil {
		return w.err
	}
	if err := w.out.Flush(); err != nil {
		return err
	}
	header := h.Sum(append([]byte(magic), digest[:]...))
	if _, err := f.WriteAt(header, 0); err != nil {
		return err
	}
	if err := f.Chmod(0400); err != nil {
		return err
	}
	if err := filesync.File(f); err != nil {
		return err
	}
	err = f.Close()
	f = nil
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(name, indexImageName(digest)); err != nil {
		return err
	}
	return syncDirectory(root)
}

type indexImageWriter struct {
	out     *bufio.Writer
	scratch [8]byte
	err     error
}

func (w *indexImageWriter) write(b []byte) {
	if w.err == nil {
		_, w.err = w.out.Write(b)
	}
}

func (w *indexImageWriter) copy(r io.Reader) {
	if w.err == nil {
		_, w.err = io.Copy(w.out, r)
	}
}

func (w *indexImageWriter) u32(v uint32) {
	imageOrder.PutUint32(w.scratch[:], v)
	w.write(w.scratch[:4])
}

func (w *indexImageWriter) u64(v uint64) {
	imageOrder.PutUint64(w.scratch[:], v)
	w.write(w.scratch[:])
}

type indexContextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w indexContextWriter) Write(b []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.w.Write(b)
}

func (w *indexImageWriter) u24(v uint32) {
	imageOrder.PutUint32(w.scratch[:], v)
	w.write(w.scratch[:3])
}
