package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/klauspost/compress/zstd"
)

const (
	dataBlockSize      = 32 << 10
	maxStoredBlockSize = 2 * dataBlockSize
	compressedMagic    = "GCPZ\x01"
)

var errCompressedFrame = errors.New("invalid compressed part frame")

// The GCPZ envelope stores independent, checksummed Zstandard frames. Both
// objects use the same envelope so they can be streamed with bounded scratch.
type partFrameWriter struct {
	w          io.Writer
	enc        *zstd.Encoder
	raw, frame []byte
}

func newPartFrameWriter(w io.Writer) (*partFrameWriter, error) {
	return newPartFrameWriterAtLevel(w, zstd.SpeedDefault)
}

func newIntakeIndexFrameWriter(w io.Writer) (*partFrameWriter, error) {
	return newPartFrameWriterAtLevel(w, zstd.SpeedFastest)
}

func newPartFrameWriterAtLevel(w io.Writer, level zstd.EncoderLevel) (*partFrameWriter, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(level), zstd.WithEncoderCRC(true))
	if err != nil {
		return nil, err
	}
	return &partFrameWriter{w: w, enc: enc, raw: make([]byte, 0, dataBlockSize)}, nil
}

func (w *partFrameWriter) Write(b []byte) (int, error) {
	size := len(b)
	for len(b) != 0 {
		n := min(len(b), dataBlockSize-len(w.raw))
		w.raw = append(w.raw, b[:n]...)
		b = b[n:]
		if len(w.raw) == dataBlockSize {
			if err := w.flush(); err != nil {
				return size - len(b), err
			}
		}
	}
	return size, nil
}

// upperSize bounds the stored bytes still to be written after appending n
// raw bytes, including the final partial frame and its envelope header.
func (w *partFrameWriter) upperSize(n int) uint64 {
	total := uint64(len(w.raw)) + uint64(n)
	blocks, tail := total/dataBlockSize, int(total%dataBlockSize)
	size := blocks * uint64(w.enc.MaxEncodedSize(dataBlockSize)+8)
	if tail != 0 {
		size += uint64(w.enc.MaxEncodedSize(tail) + 8)
	}
	return size
}

func (w *partFrameWriter) flush() error {
	if len(w.raw) == 0 {
		return nil
	}
	w.frame = w.enc.EncodeAll(w.raw, append(w.frame[:0], make([]byte, 8)...))
	binary.LittleEndian.PutUint32(w.frame, uint32(len(w.frame)-8))
	binary.LittleEndian.PutUint32(w.frame[4:], uint32(len(w.raw)))
	w.raw = w.raw[:0]
	_, err := w.w.Write(w.frame)
	return err
}

type partFrameReader struct {
	r         io.Reader
	dec       *zstd.Decoder
	buf, raw  []byte
	decodePad []byte
	at        int
	onFrame   func(header, payload []byte, rawSize uint32) error
	header    [8]byte
	digest    *v2part.Digest
}

func newPartFrameReader(r io.Reader) (*partFrameReader, error) {
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(1<<20),
		zstd.WithDecoderMaxWindow(1<<20), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		return nil, err
	}
	return &partFrameReader{r: r, dec: dec, buf: make([]byte, maxStoredBlockSize)}, nil
}

func decodeFrameHeader(header []byte) (stored, raw uint32, err error) {
	stored, raw = binary.LittleEndian.Uint32(header), binary.LittleEndian.Uint32(header[4:])
	if stored == 0 || stored > maxStoredBlockSize || raw == 0 || raw > dataBlockSize {
		return 0, 0, errCompressedFrame
	}
	return stored, raw, nil
}

func (r *partFrameReader) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if r.at == len(r.raw) {
		if err := r.nextFrame(); err != nil {
			return 0, err
		}
	}
	n := copy(b, r.raw[r.at:])
	r.at += n
	return n, nil
}

func (r *partFrameReader) nextFrame() error {
	if r.raw == nil {
		r.raw = make([]byte, 0, dataBlockSize)
	}
	raw, err := r.decodeFrame(r.raw[:0], 0)
	if err != nil {
		return err
	}
	r.raw, r.at = raw, 0
	return nil
}

func (r *partFrameReader) decodeFrame(dst []byte, expectedSize uint32) ([]byte, error) {
	if _, err := io.ReadFull(r.r, r.header[:]); err != nil {
		return nil, err
	}
	n, size, err := decodeFrameHeader(r.header[:])
	if err != nil {
		return nil, err
	}
	if expectedSize != 0 && size != expectedSize {
		return nil, errCompressedFrame
	}
	if _, err := io.ReadFull(r.r, r.buf[:n]); err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	if _, err := r.decodePayload(r.header[:], r.buf[:n], dst[:0:size], size); err != nil {
		return nil, err
	}
	return dst[:size], nil
}

// For verified local frames the scan has already pinned the complete frame
// span. Read the header and payload together to avoid a second pread.
func (r *partFrameReader) decodeVerifiedLocalFrame(data io.ReaderAt, begin, end int64, size uint32, owned bool) ([]byte, error) {
	if end-begin < 8 || end-begin > int64(len(r.buf)) {
		return nil, errCompressedFrame
	}
	frame := r.buf[:end-begin]
	if _, err := data.ReadAt(frame, begin); err != nil {
		return nil, err
	}
	header, payload := frame[:8], frame[8:]
	stored, declared, err := decodeFrameHeader(header)
	if err != nil || stored != uint32(len(payload)) || declared != size {
		return nil, errCompressedFrame
	}
	// As in the wide reader, leave room for Zstandard's fast copy loop.
	// Retain the padding only on the decoder; the cache owns an exact frame.
	const padding = 16
	if r.decodePad == nil {
		r.decodePad = make([]byte, dataBlockSize+padding)
	}
	raw, err := r.decodePayload(header, payload, r.decodePad[:0:size+padding], size)
	if err != nil {
		return nil, err
	}
	if owned {
		raw = bytes.Clone(raw)
	}
	return raw[:size:size], nil
}

func (r *partFrameReader) decodePayload(header, payload, dst []byte, size uint32) ([]byte, error) {
	if r.digest != nil && sha256.Sum256(payload) != *r.digest {
		return nil, errors.New("sealed data frame digest mismatch")
	}
	var frame zstd.Header
	if err := frame.Decode(payload); err != nil || frame.Skippable || !frame.HasCheckSum {
		return nil, errCompressedFrame
	}
	raw, err := r.dec.DecodeAll(payload, dst)
	if err != nil || len(raw) != int(size) {
		return nil, errCompressedFrame
	}
	if r.onFrame != nil {
		if err := r.onFrame(header, payload, size); err != nil {
			return nil, err
		}
	}
	return raw, nil
}
