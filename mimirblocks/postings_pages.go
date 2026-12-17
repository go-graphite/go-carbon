package mimirblocks

import (
	"context"
	"encoding/binary"
	"io"

	"github.com/golang/snappy"
)

const postingsPageBytes = 32 << 10

// Each directory entry is a little-endian offset into the packed data.
// Frames have implicit raw lengths and are stored raw if compression expands them.
type postingsPages struct {
	length int64
	index  []byte
	data   []byte
}

func postingsDirectoryBytes(length int64) int64 {
	return 4 * ((length + postingsPageBytes - 1) / postingsPageBytes)
}

func (p postingsPages) bounds(page int64) (start, end int64) {
	i := 4 * page
	start = int64(binary.LittleEndian.Uint32(p.index[i:]))
	end = int64(len(p.data))
	if i+4 < int64(len(p.index)) {
		end = int64(binary.LittleEndian.Uint32(p.index[i+4:]))
	}
	return
}

func (p postingsPages) valid() bool {
	if len(p.index) == 0 {
		return len(p.data) == 0
	}
	if binary.LittleEndian.Uint32(p.index) != 0 {
		return false
	}
	for i := int64(0); i < int64(len(p.index))/4; i++ {
		start, end := p.bounds(i)
		if end <= start || end > int64(len(p.data)) || end-start > min(postingsPageBytes, p.length-i*postingsPageBytes) {
			return false
		}
	}
	return true
}

func (p postingsPages) page(pos int64) ([]byte, error) {
	page := pos / postingsPageBytes
	start, end := p.bounds(page)
	frame := p.data[start:end]
	length := min(postingsPageBytes, p.length-page*postingsPageBytes)
	if end-start != length {
		n, err := snappy.DecodedLen(frame)
		if err != nil || int64(n) != length {
			return nil, errSparseHeader
		}
		frame, err = snappy.Decode(nil, frame)
		if err != nil {
			return nil, err
		}
	}
	return frame[pos%postingsPageBytes:], nil
}

// read exposes the original table offsets. A record can cross any number of
// pages. Returned slices remain valid while the caller parses the record.
func (p postingsPages) read(ctx context.Context, pos int64, n int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	first, err := p.page(pos)
	if err != nil || len(first) >= n {
		return first, err
	}
	result := make([]byte, n)
	for copied := copy(result, first); copied < n; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		next, err := p.page(pos + int64(copied))
		if err != nil {
			return nil, err
		}
		copied += copy(result[copied:], next)
	}
	return result, nil
}

// Pack the already verified table in place. Each frame is no longer than its
// input, so writes only touch bytes through the current input frame.
func packPostings(ctx context.Context, file io.WriterAt, dirStart, dataStart int64, raw []byte) (int64, error) {
	dir := make([]byte, postingsDirectoryBytes(int64(len(raw))))
	scratch := make([]byte, snappy.MaxEncodedLen(postingsPageBytes))
	var written int64
	for pos := 0; pos < len(raw); pos += postingsPageBytes {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		frame := raw[pos:min(pos+postingsPageBytes, len(raw))]
		binary.LittleEndian.PutUint32(dir[4*(pos/postingsPageBytes):], uint32(written))
		encoded := snappy.Encode(scratch, frame)
		if len(encoded) < len(frame) {
			frame = encoded
		}
		if written != int64(pos) || len(frame) != min(postingsPageBytes, len(raw)-pos) {
			// A raw mmap frame may overlap the destination. Copy it
			// before WriteAt so no source bytes change during the write.
			copy(scratch, frame)
			if _, err := file.WriteAt(scratch[:len(frame)], dataStart+written); err != nil {
				return 0, err
			}
		}
		written += int64(len(frame))
	}
	if _, err := file.WriteAt(dir, dirStart); err != nil {
		return 0, err
	}
	return dataStart + written, nil
}
