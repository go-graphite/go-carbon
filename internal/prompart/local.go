package prompart

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// partReader holds the opened objects for one exact descriptor. Every byte
// read is covered by the descriptor's size and digest checks at finish.
type partReader struct {
	desc        partDescriptor
	data, index *partInput
	offset      uint64
	text        []byte
}

func openPart(root *os.Root, digest v2part.Digest) (*partReader, error) {
	f, err := root.Open(descriptorName)
	if err != nil {
		return nil, err
	}
	d, err := readPartDescriptor(f, digest)
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	data, err := openPartInput(root, d.Files[0], floatDataMagic)
	if err != nil {
		return nil, err
	}
	index, err := openPartInput(root, d.Files[1], floatIndexMagic)
	if err != nil {
		return nil, errors.Join(err, data.f.Close())
	}
	return &partReader{desc: d, data: data, index: index, offset: uint64(len(floatDataMagic))}, nil
}

func (p *partReader) close() error {
	return errors.Join(p.data.f.Close(), p.index.f.Close())
}

func (p *partReader) next(labels []prom.Label) (run, error) {
	n, err := binary.ReadUvarint(p.index)
	if err != nil {
		return run{}, err
	}
	if n != uint64(len(labels)) {
		return run{}, errors.New("readback label count differs from TSDB")
	}
	for _, label := range labels {
		if err := p.matchText(label.Name); err != nil {
			return run{}, err
		}
		if err := p.matchText(label.Value); err != nil {
			return run{}, err
		}
	}
	var r run
	if r.Offset, err = binary.ReadUvarint(p.index); err != nil {
		return run{}, err
	}
	if r.Bytes, err = binary.ReadUvarint(p.index); err != nil {
		return run{}, err
	}
	if r.MinMS, err = binary.ReadVarint(p.index); err != nil {
		return run{}, err
	}
	if r.MaxMS, err = binary.ReadVarint(p.index); err != nil {
		return run{}, err
	}
	if r.Offset != p.offset || r.Bytes == 0 || r.Bytes%sampleBytes != 0 ||
		p.offset > p.data.ref.Bytes || r.Bytes > p.data.ref.Bytes-p.offset || r.MinMS > r.MaxMS {
		return run{}, errors.New("invalid sealed sample run")
	}
	p.offset += r.Bytes
	return r, nil
}

func (p *partReader) matchText(want string) error {
	n, err := binary.ReadUvarint(p.index)
	if err != nil {
		return err
	}
	if n != uint64(len(want)) {
		return errors.New("readback label length differs from TSDB")
	}
	if cap(p.text) < len(want) {
		p.text = make([]byte, len(want))
	}
	p.text = p.text[:len(want)]
	if _, err := io.ReadFull(p.index, p.text); err != nil {
		return err
	}
	if string(p.text) != want {
		return errors.New("readback label differs from TSDB")
	}
	return nil
}

type pointBits struct {
	Timestamp int64
	Bits      uint64
}

func expectedBits(s sample) pointBits {
	return pointBits{s.Timestamp, math.Float64bits(s.Value)}
}

func (p *partReader) point() (pointBits, error) {
	raw, err := p.data.Peek(sampleBytes)
	if err != nil {
		return pointBits{}, err
	}
	point := pointBits{int64(binary.LittleEndian.Uint64(raw[:8])), binary.LittleEndian.Uint64(raw[8:])}
	_, err = p.data.Discard(sampleBytes)
	return point, err
}

func (p *partReader) finish() error {
	if p.offset != p.data.ref.Bytes {
		return errors.New("sealed data length differs from sample runs")
	}
	return errors.Join(p.data.finish(), p.index.finish())
}

type partInput struct {
	*bufio.Reader
	ref  blob
	f    *os.File
	read *io.LimitedReader
	hash hash.Hash
}

func openPartInput(root *os.Root, ref blob, magic string) (*partInput, error) {
	f, err := root.Open(ref.Name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != ref.Bytes {
		return nil, errors.Join(fmt.Errorf("sealed %s length or type mismatch", ref.Name), f.Close())
	}
	h := sha256.New()
	read := &io.LimitedReader{R: f, N: int64(ref.Bytes) + 1}
	r := bufio.NewReaderSize(io.TeeReader(read, h), partIOBuffer)
	got, err := r.Peek(len(magic))
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if string(got) != magic {
		return nil, errors.Join(fmt.Errorf("invalid %s header", ref.Name), f.Close())
	}
	_, _ = r.Discard(len(magic))
	return &partInput{Reader: r, ref: ref, f: f, read: read, hash: h}, nil
}

func (p *partInput) finish() error {
	if _, err := p.ReadByte(); err != io.EOF {
		if err == nil {
			err = errors.New("unexpected trailing bytes")
		}
		return fmt.Errorf("readback %s: %w", p.ref.Name, err)
	}
	if p.read.N != 1 || !bytes.Equal(p.hash.Sum(nil), p.ref.SHA256[:]) {
		return fmt.Errorf("sealed %s digest or length mismatch", p.ref.Name)
	}
	return nil
}
