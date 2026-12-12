package v2dict

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"

	mmap "github.com/blevesearch/mmap-go"
	"github.com/zeebo/xxh3"
)

// Levels consist of front-coded 32-entry LZ4 blocks, u32 block offsets,
// u32 reverse positions, a Bloom filter, the scope table and a checksummed footer. Block
// headers hold the first full key so a name lookup only decompresses one block.
// Within a level, a scope's IDs form a contiguous range.
const (
	levelMagic   = "GCDICT01"
	blockEntries = 32
	footerBytes  = len(levelMagic) + 4*4
	// A key's bytes can occur in the data, block header and scope table.
	maxLevelBytes = 3 * maxBufferBytes
	maxBlockBytes = blockEntries * (maxKeyBytes + 24)
)

var (
	errCorrupt = errors.New("v2dict: corrupt level")
	checksum   = crc32.MakeTable(crc32.Castagnoli)
)

type levelScope struct {
	key         string
	base, count uint32
	first       uint32
}

type level struct {
	path    string
	mapped  mmap.MMap
	offsets []byte
	dataEnd int
	reverse int
	n       int
	filter  bloom
	scopes  []levelScope
}

// levelData is the same byte-addressed reader for both storage modes.
// A portable lookup opens the file for the duration of a single probe.
type levelData struct {
	mapped []byte
	file   *os.File
}

func (d levelData) read(off, n int) ([]byte, error) {
	if d.mapped != nil {
		return d.mapped[off : off+n], nil
	}
	b := make([]byte, n)
	_, err := d.file.ReadAt(b, int64(off))
	return b, err
}

func (l *level) data() (levelData, func(), error) {
	if l.mapped != nil {
		return levelData{mapped: l.mapped}, func() {}, nil
	}
	f, err := os.Open(l.path)
	if err != nil {
		return levelData{}, nil, err
	}
	return levelData{file: f}, func() { _ = f.Close() }, nil
}

func (l *level) close() error {
	if l.mapped == nil {
		return nil
	}
	return l.mapped.Unmap()
}

func openLevel(path string, portable bool) (_ *level, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() < int64(footerBytes) || info.Size() > maxLevelBytes {
		return nil, errCorrupt
	}
	l := &level{path: path}
	if !portable {
		// If mapping is unavailable, the bounded ReadAt path reads the same
		// versioned format and still validates every byte.
		l.mapped, _ = mmap.Map(f, mmap.RDONLY, 0)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.close())
		}
	}()
	data := levelData{mapped: l.mapped, file: f}
	end := int(info.Size()) - footerBytes
	footer, err := data.read(end, footerBytes)
	if err != nil {
		return nil, err
	}
	if string(footer[:len(levelMagic)]) != levelMagic {
		return nil, errCorrupt
	}
	fields := footer[len(levelMagic):]
	n, dataEnd, scopeStart := binary.LittleEndian.Uint32(fields), binary.LittleEndian.Uint32(fields[4:]), binary.LittleEndian.Uint32(fields[8:])
	if n == 0 || n > maxBufferBytes/96 || dataEnd == 0 ||
		uint64(dataEnd)+4*uint64((n+blockEntries-1)/blockEntries)+4*uint64(n)+uint64(filterBytes(int(n))) != uint64(scopeStart) ||
		uint64(scopeStart) >= uint64(end) {
		return nil, errCorrupt
	}
	var sum uint32
	if l.mapped != nil {
		sum = crc32.Checksum(l.mapped[:len(l.mapped)-4], checksum)
	} else {
		h := crc32.New(checksum)
		if _, err := io.Copy(h, io.NewSectionReader(f, 0, info.Size()-4)); err != nil {
			return nil, err
		}
		sum = h.Sum32()
	}
	if sum != binary.LittleEndian.Uint32(fields[12:]) {
		return nil, errCorrupt
	}
	l.n, l.dataEnd = int(n), int(dataEnd)
	blocks := (l.n + blockEntries - 1) / blockEntries
	l.reverse = l.dataEnd + 4*blocks
	l.offsets, err = data.read(l.dataEnd, 4*blocks)
	if err != nil {
		return nil, err
	}
	previous := -1
	for b := range blocks {
		off := l.blockOffset(b)
		if (b == 0 && off != 0) || off <= previous || off >= l.dataEnd {
			return nil, errCorrupt
		}
		previous = off
	}
	filter, err := data.read(l.reverse+4*l.n, filterBytes(l.n))
	if err != nil {
		return nil, err
	}
	l.filter = filter
	tab, err := data.read(int(scopeStart), end-int(scopeStart))
	if err != nil {
		return nil, err
	}
	var rows uint32
	for len(tab) > 0 {
		if len(tab) < 2 || len(l.scopes) == maxScopes {
			return nil, errCorrupt
		}
		k := int(binary.LittleEndian.Uint16(tab))
		tab = tab[2:]
		if k < 4 || len(tab) < k+8 || bytes.IndexByte(tab[:k], 0) != k-3 {
			return nil, errCorrupt
		}
		s := levelScope{
			key: string(tab[:k]), base: binary.LittleEndian.Uint32(tab[k:]),
			count: binary.LittleEndian.Uint32(tab[k+4:]), first: rows,
		}
		if s.count == 0 || s.count > n-rows || s.count > math.MaxUint32-s.base ||
			(len(l.scopes) != 0 && l.scopes[len(l.scopes)-1].key >= s.key) {
			return nil, errCorrupt
		}
		rows += s.count
		l.scopes = append(l.scopes, s)
		tab = tab[k+8:]
	}
	if rows != n {
		return nil, errCorrupt
	}
	return l, nil
}

func (l *level) blockOffset(b int) int {
	return int(binary.LittleEndian.Uint32(l.offsets[4*b:]))
}

func (l *level) blockBounds(b int) (start, end int) {
	start, end = l.blockOffset(b), l.dataEnd
	if b+1 < len(l.offsets)/4 {
		end = l.blockOffset(b + 1)
	}
	return start, end
}

func (l *level) blockKey(data levelData, b int) ([]byte, int, error) {
	start, end := l.blockBounds(b)
	if end-start < 7 {
		return nil, 0, errCorrupt
	}
	size, err := data.read(start, 2)
	if err != nil {
		return nil, 0, err
	}
	n := int(binary.LittleEndian.Uint16(size))
	if n == 0 || n > end-start-7 {
		return nil, 0, errCorrupt
	}
	first, err := data.read(start+2, n)
	return first, start + 2 + n, err
}

type blockReader struct {
	key []byte
	raw []byte
}

func (l *level) readBlock(data levelData, b int) (blockReader, error) {
	_, off, err := l.blockKey(data, b)
	if err != nil {
		return blockReader{}, err
	}
	_, end := l.blockBounds(b)
	size, err := data.read(off, 4)
	if err != nil {
		return blockReader{}, err
	}
	rawLen := binary.LittleEndian.Uint32(size)
	if rawLen == 0 || rawLen > maxBlockBytes || uint64(end-off-4) > uint64(rawLen) {
		return blockReader{}, errCorrupt
	}
	compressed, err := data.read(off+4, end-off-4)
	if err != nil {
		return blockReader{}, err
	}
	raw, err := decompressBlock(make([]byte, int(rawLen)), compressed)
	return blockReader{raw: raw}, err
}

func (b *blockReader) next() (uint32, error) {
	shared, a := binary.Uvarint(b.raw)
	if a <= 0 || shared > uint64(len(b.key)) {
		return 0, errCorrupt
	}
	tail, n := binary.Uvarint(b.raw[a:])
	if n <= 0 || tail > uint64(len(b.raw)-a-n) || tail+shared > maxKeyBytes {
		return 0, errCorrupt
	}
	end := a + n + int(tail)
	id, k := binary.Uvarint(b.raw[end:])
	if k <= 0 || id >= math.MaxUint32 {
		return 0, errCorrupt
	}
	b.key = append(b.key[:int(shared)], b.raw[a+n:end]...)
	b.raw = b.raw[end+k:]
	return uint32(id), nil
}

func (l *level) findScope(key []byte) (levelScope, bool) {
	i := sort.Search(len(l.scopes), func(i int) bool { return l.scopes[i].key >= string(key) })
	if i < len(l.scopes) && l.scopes[i].key == string(key) {
		return l.scopes[i], true
	}
	return levelScope{}, false
}

func (l *level) lookup(key []byte, s levelScope) (uint32, bool, error) {
	data, close, err := l.data()
	if err != nil {
		return 0, false, err
	}
	defer close()
	first := int(s.first) / blockEntries
	lo, hi := first, (int(s.first+s.count)-1)/blockEntries+1
	for lo < hi {
		mid := lo + (hi-lo)/2
		start, _, err := l.blockKey(data, mid)
		if err != nil {
			return 0, false, err
		}
		if bytes.Compare(start, key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	b := max(first, lo-1)
	block, err := l.readBlock(data, b)
	if err != nil {
		return 0, false, err
	}
	for i := b * blockEntries; i < min(l.n, (b+1)*blockEntries); i++ {
		id, err := block.next()
		if err != nil {
			return 0, false, err
		}
		switch bytes.Compare(block.key, key) {
		case 0:
			if id < s.base || id-s.base >= s.count {
				return 0, false, errCorrupt
			}
			return id, true, nil
		case 1:
			return 0, false, nil
		}
	}
	return 0, false, nil
}

func (l *level) lookupID(s levelScope, id uint32) (string, error) {
	data, close, err := l.data()
	if err != nil {
		return "", err
	}
	defer close()
	reverse, err := data.read(l.reverse+4*int(s.first+id-s.base), 4)
	if err != nil {
		return "", err
	}
	pos := binary.LittleEndian.Uint32(reverse)
	if pos < s.first || pos-s.first >= s.count {
		return "", errCorrupt
	}
	block, err := l.readBlock(data, int(pos)/blockEntries)
	if err != nil {
		return "", err
	}
	var got uint32
	for range pos%blockEntries + 1 {
		got, err = block.next()
		if err != nil {
			return "", err
		}
	}
	if got != id || len(block.key) <= len(s.key) || !bytes.HasPrefix(block.key, []byte(s.key)) {
		return "", errCorrupt
	}
	return string(block.key[len(s.key):]), nil
}

func writeLevel(path string, t *memtable) error {
	var image, offsets, raw, codec []byte
	filter := make(bloom, filterBytes(len(t.refs)))
	for start := 0; start < len(t.refs); start += blockEntries {
		end := min(start+blockEntries, len(t.refs))
		raw = raw[:0]
		var previous []byte
		for _, r := range t.refs[start:end] {
			key := t.arena[r.start:r.end]
			filter.add(xxh3.Hash(key))
			shared := sharedPrefix(previous, key)
			raw = binary.AppendUvarint(raw, uint64(shared))
			raw = binary.AppendUvarint(raw, uint64(len(key)-shared))
			raw = append(raw, key[shared:]...)
			raw = binary.AppendUvarint(raw, uint64(r.id))
			previous = key
		}
		var err error
		codec, err = compressBlock(codec, raw)
		if err != nil {
			return err
		}
		first := t.refs[start]
		firstKey := t.arena[first.start:first.end]
		offsets = binary.LittleEndian.AppendUint32(offsets, uint32(len(image)))
		image = binary.LittleEndian.AppendUint16(image, uint16(len(firstKey)))
		image = append(image, firstKey...)
		image = binary.LittleEndian.AppendUint32(image, uint32(len(raw)))
		image = append(image, codec...)
	}
	dataEnd := len(image)
	image = append(image, offsets...)
	reverseStart := len(image)
	image = append(image, make([]byte, 4*len(t.refs))...)
	image = append(image, filter...)
	scopeStart := len(image)
	for start := 0; start < len(t.refs); {
		first := t.refs[start]
		key := t.arena[first.start:first.end]
		scope := key[:scopeLen(key)]
		base := first.id
		end := start + 1
		for ; end < len(t.refs); end++ {
			r := t.refs[end]
			if candidate := t.arena[r.start:r.end]; scopeLen(candidate) != len(scope) || !bytes.HasPrefix(candidate, scope) {
				break
			}
			base = min(base, r.id)
		}
		// Assign advances each scope densely; sorted keys need a reverse index.
		for i, r := range t.refs[start:end] {
			reverse := start + int(r.id-base)
			binary.LittleEndian.PutUint32(image[reverseStart+4*reverse:], uint32(start+i))
		}
		image = binary.LittleEndian.AppendUint16(image, uint16(len(scope)))
		image = append(image, scope...)
		image = binary.LittleEndian.AppendUint32(image, base)
		image = binary.LittleEndian.AppendUint32(image, uint32(end-start))
		start = end
	}
	image = append(image, levelMagic...)
	image = binary.LittleEndian.AppendUint32(image, uint32(len(t.refs)))
	image = binary.LittleEndian.AppendUint32(image, uint32(dataEnd))
	image = binary.LittleEndian.AppendUint32(image, uint32(scopeStart))
	image = binary.LittleEndian.AppendUint32(image, crc32.Checksum(image, checksum))
	return publishLevel(path, image)
}

func sharedPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// Bloom probes stay in one cache line. The enclosing CRC covers the filter
// so corruption cannot hide names.
type bloom []byte

func filterBytes(n int) int { return max(64, (n*10+511)/512*64) }

func (f bloom) line(hash uint64) bloom {
	start := int((hash>>32)%uint64(len(f)/64)) * 64
	return f[start : start+64]
}

func (f bloom) add(hash uint64) {
	line := f.line(hash)
	x, delta := bits.RotateLeft64(hash, 31), hash|1
	for range 7 {
		bit := x & 511
		line[bit/8] |= 1 << (bit % 8)
		x += delta
	}
}

func (f bloom) test(hash uint64) bool {
	line := f.line(hash)
	x, delta := bits.RotateLeft64(hash, 31), hash|1
	for range 7 {
		bit := x & 511
		if line[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		x += delta
	}
	return true
}

func publishLevel(path string, image []byte) error {
	dir := filepath.Dir(path)
	tmp := filepath.Join(dir, levelTemp)
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	_, err = f.Write(image)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(dir)
}
