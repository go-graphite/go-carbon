package prometheus

import (
	"bufio"
	"encoding/binary"
	"io"
)

type lz4FrameBoundary uint8

const (
	lz4Magic lz4FrameBoundary = iota
	lz4Descriptor
	lz4Block
	lz4SkipSize
	lz4End
	lz4PassThrough
)

// Mimir stops at the first LZ4 frame. Limit the decoder's input at that
// boundary so a concatenated frame cannot contribute additional samples.
// The decoder still validates all bytes in the frame it consumes.
type firstLZ4Frame struct {
	src       *bufio.Reader
	next      lz4FrameBoundary
	remaining int64
	flags     byte
}

func (r *firstLZ4Frame) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.remaining == 0 {
		switch r.next {
		case lz4End:
			return 0, io.EOF
		case lz4PassThrough:
			return r.src.Read(p)
		case lz4Descriptor:
			flags, err := r.src.Peek(1)
			if err != nil {
				return r.src.Read(p)
			}
			r.flags = flags[0]
			r.remaining = 3 // FLG, BD and header checksum
			if r.flags&0x08 != 0 {
				r.remaining += 8 // content size
			}
			if r.flags&0x01 != 0 {
				r.remaining += 4 // dictionary ID
			}
			r.next = lz4Block
		default:
			// Magic, skippable frame size and data block size are all
			// four-byte little-endian fields.
			header, err := r.src.Peek(4)
			if err != nil {
				return r.src.Read(p)
			}
			value := binary.LittleEndian.Uint32(header)
			r.remaining = 4
			switch r.next {
			case lz4Magic:
				switch {
				case value == 0x184d2204:
					r.next = lz4Descriptor
				case value&0xfffffff0 == 0x184d2a50:
					r.next = lz4SkipSize
				default:
					// Legacy frames have no end marker. Let the decoder
					// handle them and report errors for unknown magic.
					r.next = lz4PassThrough
				}
			case lz4SkipSize:
				r.remaining += int64(value)
				r.next = lz4Magic
			case lz4Block:
				if value == 0 {
					r.next = lz4End
					if r.flags&0x04 != 0 {
						r.remaining += 4 // content checksum
					}
				} else {
					r.remaining += int64(value & 0x7fffffff)
					if r.flags&0x10 != 0 {
						r.remaining += 4 // block checksum
					}
				}
			}
		}
	}
	n, err := r.src.Read(p[:min(int64(len(p)), r.remaining)])
	r.remaining -= int64(n)
	return n, err
}
