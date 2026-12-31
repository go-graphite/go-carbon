package v2daemon

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

const promCheckpointImageBuffer = 64 << 10

type promCheckpointImage struct {
	*io.SectionReader
	file   *os.File
	digest v2part.Digest
}

func (image *promCheckpointImage) close() {
	if image != nil && image.file != nil {
		image.file.Close()
		image.file = nil
	}
}

func createPromCheckpointImage(dir string) (*os.File, error) {
	file, err := os.CreateTemp(dir, ".full-checkpoint-*")
	if err != nil {
		return nil, err
	}
	// The file is private scratch. Unlink it while open so that interrupted
	// preparations never leave a full image behind.
	if err := os.Remove(file.Name()); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

type promCheckpointContextWriter struct {
	ctx context.Context
	io.Writer
}

func (w promCheckpointContextWriter) Write(raw []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.Writer.Write(raw)
}

type promCheckpointImageOutput struct {
	buf   *bufio.Writer
	err   error
	fixed [binary.MaxVarintLen64]byte
}

func writePromCheckpointImage(ctx context.Context, dir string, encode func(*promCheckpointImageOutput)) (_ *promCheckpointImage, err error) {
	file, err := createPromCheckpointImage(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, file.Close())
		}
	}()
	hash := sha256.New()
	out := &promCheckpointImageOutput{
		buf: bufio.NewWriterSize(promCheckpointContextWriter{ctx, io.MultiWriter(file, hash)}, promCheckpointImageBuffer),
	}
	encode(out)
	if out.err != nil {
		return nil, out.err
	}
	if err := out.buf.Flush(); err != nil {
		return nil, err
	}
	sum := hash.Sum(nil)
	if _, err := file.Write(sum); err != nil {
		return nil, err
	}
	hash.Write(sum)
	size, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	if size > prompart.MaxIntakeCheckpointBaseBytes {
		return nil, fmt.Errorf("%w: full checkpoint exceeds shard manifest capacity", errPromCheckpoint)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	digest := v2part.Digest(hash.Sum(nil))
	return &promCheckpointImage{SectionReader: io.NewSectionReader(file, 0, size), file: file, digest: digest}, nil
}

func (out *promCheckpointImageOutput) bytes(raw []byte) {
	if out.err == nil {
		_, out.err = out.buf.Write(raw)
	}
}

func (out *promCheckpointImageOutput) byte(value byte) {
	if out.err == nil {
		out.err = out.buf.WriteByte(value)
	}
}

func (out *promCheckpointImageOutput) uint64(value uint64) {
	raw := out.fixed[:8]
	binary.LittleEndian.PutUint64(raw, value)
	out.bytes(raw)
}

func (out *promCheckpointImageOutput) count(n int) {
	size := binary.PutUvarint(out.fixed[:], uint64(n))
	out.bytes(out.fixed[:size])
}

func (out *promCheckpointImageOutput) fieldSize(n int) {
	// Keep the maximum size of one length-prefixed field compatible with
	// the former bound on the whole image.
	if out.err == nil && n > promCheckpointLimit {
		out.err = fmt.Errorf("%w: full checkpoint field exceeds size limit", errPromCheckpoint)
	}
	out.count(n)
}

func (out *promCheckpointImageOutput) data(raw []byte) {
	out.fieldSize(len(raw))
	out.bytes(raw)
}

func (out *promCheckpointImageOutput) text(s string) {
	out.fieldSize(len(s))
	if out.err == nil {
		_, out.err = out.buf.WriteString(s)
	}
}

type promCheckpointImageInput struct {
	buf       *bufio.Reader
	remaining int64
	err       error
	fixed     [8]byte
}

func newPromCheckpointImageInput(raw *io.SectionReader) *promCheckpointImageInput {
	return &promCheckpointImageInput{buf: bufio.NewReaderSize(raw, promCheckpointImageBuffer), remaining: raw.Size()}
}

func (in *promCheckpointImageInput) take(dst []byte) {
	if in.err != nil {
		return
	}
	if int64(len(dst)) > in.remaining {
		in.err = errPromCheckpoint
		return
	}
	if _, err := io.ReadFull(in.buf, dst); err != nil {
		in.err = errors.Join(errPromCheckpoint, err)
		return
	}
	in.remaining -= int64(len(dst))
}

func (in *promCheckpointImageInput) ReadByte() (byte, error) {
	if in.err != nil {
		return 0, in.err
	}
	value, err := in.buf.ReadByte()
	if err == nil {
		in.remaining--
	}
	return value, err
}

func (in *promCheckpointImageInput) uint64() uint64 {
	in.take(in.fixed[:])
	return binary.LittleEndian.Uint64(in.fixed[:])
}

func (in *promCheckpointImageInput) count(minBytes int) int {
	value, err := binary.ReadUvarint(in)
	if err != nil || value > math.MaxInt || value > uint64(in.remaining/int64(minBytes)) {
		in.err = errPromCheckpoint
		return 0
	}
	return int(value)
}

func (in *promCheckpointImageInput) data(dst []byte) []byte {
	n := in.count(1)
	if in.err != nil || n > promCheckpointLimit {
		in.err = errPromCheckpoint
		return nil
	}
	if n > cap(dst) {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	in.take(dst)
	return dst
}
