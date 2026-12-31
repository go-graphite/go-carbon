package recovery

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

// Legacy capture frames are read-only upgrade compatibility for one release.
// New capture files are ordinary input-log segments.
// Old frames are independent zstd blocks of the ordinary legacy records.
// A completed write publishes the entire frame; a torn final frame contributes
// no acknowledged submission. CRC detects corruption before any record applies.
const CaptureHeaderSize = 24
const captureMagic = 0x32534347 // GCS2
const maxCaptureRaw = 64 << 20

func CaptureFrameSize(header []byte) (int, error) {
	if len(header) != CaptureHeaderSize || binary.LittleEndian.Uint32(header) != captureMagic {
		return 0, errors.New("invalid capture frame header")
	}
	compressed, raw := binary.LittleEndian.Uint32(header[4:]), binary.LittleEndian.Uint32(header[8:])
	if compressed > maxCaptureRaw || raw > maxCaptureRaw || compressed == 0 {
		return 0, errors.New("capture frame exceeds record bounds")
	}
	return CaptureHeaderSize + int(compressed), nil
}
func DecodeCaptureFrame(dec *zstd.Decoder, frame, raw []byte) ([]byte, int, error) {
	if len(frame) < CaptureHeaderSize {
		return nil, 0, io.ErrUnexpectedEOF
	}
	size, err := CaptureFrameSize(frame[:CaptureHeaderSize])
	if err != nil {
		return nil, 0, err
	}
	if len(frame) != size {
		return nil, 0, io.ErrUnexpectedEOF
	}
	if crc32.Update(crc32.Checksum(frame[:16], castagnoli), castagnoli, frame[CaptureHeaderSize:]) != binary.LittleEndian.Uint32(frame[16:]) {
		return nil, 0, errors.New("capture frame checksum mismatch")
	}
	raw, err = dec.DecodeAll(frame[CaptureHeaderSize:], raw[:0])
	if err != nil {
		return nil, 0, err
	}
	if len(raw) != int(binary.LittleEndian.Uint32(frame[8:])) {
		return nil, 0, errors.New("capture frame decoded length mismatch")
	}
	return raw, int(binary.LittleEndian.Uint32(frame[12:])), nil
}
func ReadCaptureFile(path string, visit func(*points.Points)) (int, error) {
	return ReadCaptureFileBorrowed(path, func(name []byte, data []points.Point) {
		visit(&points.Points{Metric: string(name), Data: append([]points.Point(nil), data...)})
	})
}
func ReadCaptureFileBorrowed(path string, visit func([]byte, []points.Point)) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	if inputlog.IsSegment(f) {
		replay, err := inputlog.NewSegmentReplay(f)
		if err != nil {
			return 0, err
		}
		defer replay.Close()
		info, err := f.Stat()
		if err != nil {
			return 0, err
		}
		total := 0
		for {
			records, _, n, err := replay.Next(info.Size())
			if errors.Is(err, io.EOF) {
				return total, nil
			}
			if err != nil {
				return total, err
			}
			for _, p := range records {
				visit([]byte(p.Metric), p.Data)
			}
			total += n
		}
	}
	return ReadCaptureReaderBorrowed(f, visit)
}

// ReadCaptureReader passes records whose names and points the visitor can retain.
func ReadCaptureReader(reader io.Reader, visit func(*points.Points)) (int, error) {
	return ReadCaptureReaderBorrowed(reader, func(name []byte, data []points.Point) {
		visit(&points.Points{Metric: string(name), Data: append([]points.Point(nil), data...)})
	})
}

func ReadCaptureReaderBorrowed(reader io.Reader, visit func([]byte, []points.Point)) (int, error) {
	return ReadCaptureFrames(reader, func(raw []byte, n int) error {
		actual := 0
		err := points.ReadBinaryBytesBorrowed(raw, func(name []byte, data []points.Point) { actual += len(data); visit(name, data) })
		if err == nil && actual != n {
			return fmt.Errorf("capture frame point count: got %d want %d", actual, n)
		}
		return err
	})
}

// ReadCaptureFrames lends complete, checksum-verified frames until visit returns.
// A torn final frame is never delivered. Each caller owns its decoder and reader.
func ReadCaptureFrames(reader io.Reader, visit func([]byte, int) error) (int, error) {
	return ReadCaptureFramesBuffer(reader, 256<<10, visit)
}
func ReadCaptureFramesBuffer(reader io.Reader, buffer int, visit func([]byte, int) error) (int, error) {
	return readCaptureFramesBuffer(reader, buffer, func(raw []byte, n int, _ int64) ([]byte, error) {
		return raw, visit(raw, n)
	})
}

// readCaptureFramesBuffer lets a pipeline exchange ownership of its decode
// buffer. The returned buffer is the only one the reader may overwrite.
func readCaptureFramesBuffer(reader io.Reader, buffer int, visit func([]byte, int, int64) ([]byte, error)) (int, error) {
	reader = bufio.NewReaderSize(reader, max(4096, buffer))
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxCaptureRaw))
	if err != nil {
		return 0, err
	}
	defer dec.Close()
	var header [CaptureHeaderSize]byte
	var frame, raw []byte
	count := 0
	var offset int64
	for {
		_, err := io.ReadFull(reader, header[:])
		if errors.Is(err, io.EOF) {
			return count, nil
		}
		if err != nil {
			return count, err
		}
		size, err := CaptureFrameSize(header[:])
		if err != nil {
			return count, err
		}
		if cap(frame) < size {
			frame = make([]byte, size)
		} else {
			frame = frame[:size]
		}
		copy(frame, header[:])
		if _, err = io.ReadFull(reader, frame[CaptureHeaderSize:]); err != nil {
			return count, err
		}
		var n int
		raw, n, err = DecodeCaptureFrame(dec, frame, raw)
		if err != nil {
			return count, err
		}
		offset += int64(size)
		if raw, err = visit(raw, n, offset); err != nil {
			return count, err
		}
		count += n
	}
}
