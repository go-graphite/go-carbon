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
	rawBytes    uint64
	text        []byte
	runData     bytes.Buffer
	samples     []sample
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
	native := d.Version == localNativeVersion
	magic, rawBytes := floatDataMagic, d.Files[0].Bytes
	if native {
		magic, rawBytes = rawDataMagic, d.DataRawBytes
	}
	data, err := openPartInput(root, d.Files[0], magic, native)
	if err != nil {
		return nil, err
	}
	index, err := openPartInput(root, d.Files[1], floatIndexMagic, native)
	if err != nil {
		return nil, errors.Join(err, data.close())
	}
	return &partReader{desc: d, data: data, index: index, offset: uint64(len(magic)), rawBytes: rawBytes}, nil
}

func (p *partReader) close() error {
	return errors.Join(p.data.close(), p.index.close())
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
	if r.Offset != p.offset || r.Bytes == 0 || p.offset > p.rawBytes ||
		r.Bytes > p.rawBytes-p.offset || r.MinMS > r.MaxMS {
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

// readRun returns a complete run only after its frames, count and time bounds
// have been checked. The verifier derives the allocation bound from the source
// series, so a damaged index cannot request an arbitrary amount of memory.
func (p *partReader) readRun(r run, count int, byteLimit uint64) ([]sample, error) {
	fixed := p.desc.Version == localFloatVersion
	if r.Bytes > byteLimit || fixed && r.Bytes != uint64(count)*sampleBytes {
		return nil, errors.New("sealed sample run length differs from TSDB")
	}
	p.runData.Reset()
	if _, err := io.CopyN(&p.runData, p.data, int64(r.Bytes)); err != nil {
		return nil, err
	}
	clear(p.samples)
	dst, data := p.samples[:0], p.runData.Bytes()
	if fixed {
		for len(data) != 0 {
			dst = append(dst, sample{Timestamp: int64(binary.LittleEndian.Uint64(data[:8])), Value: math.Float64frombits(binary.LittleEndian.Uint64(data[8:]))})
			data = data[sampleBytes:]
		}
	} else {
		var err error
		dst, err = decodeNativeRun(data, count, dst)
		if err != nil {
			return nil, err
		}
	}
	if len(dst) != count || count == 0 || dst[0].Timestamp != r.MinMS || dst[count-1].Timestamp != r.MaxMS {
		return nil, errors.New("decoded samples do not cover run bounds")
	}
	for i := 1; i < len(dst); i++ {
		if dst[i].Timestamp <= dst[i-1].Timestamp {
			return nil, errors.New("unordered sealed samples")
		}
	}
	p.samples = dst
	return dst, nil
}

func (p *partReader) finish() error {
	if p.offset != p.rawBytes {
		return errors.New("sealed data length differs from sample runs")
	}
	return errors.Join(p.data.finish(), p.index.finish())
}

type partInput struct {
	*bufio.Reader
	ref    blob
	f      *os.File
	read   *io.LimitedReader
	hash   hash.Hash
	frames *partFrameReader
}

func openPartInput(root *os.Root, ref blob, magic string, compressed bool) (*partInput, error) {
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
	var raw io.Reader = io.TeeReader(read, h)
	p := &partInput{ref: ref, f: f, read: read, hash: h}
	if compressed {
		var header [len(compressedMagic)]byte
		if _, err := io.ReadFull(raw, header[:]); err != nil || string(header[:]) != compressedMagic {
			return nil, errors.Join(fmt.Errorf("invalid %s compression header", ref.Name), err, p.close())
		}
		p.frames, err = newPartFrameReader(raw)
		if err != nil {
			return nil, errors.Join(err, p.close())
		}
		raw = p.frames
	}
	p.Reader = bufio.NewReaderSize(raw, partIOBuffer)
	got, err := p.Peek(len(magic))
	if err != nil || string(got) != magic {
		return nil, errors.Join(fmt.Errorf("invalid %s header", ref.Name), err, p.close())
	}
	_, _ = p.Discard(len(magic))
	return p, nil
}

func (p *partInput) close() error {
	if p.frames != nil {
		p.frames.dec.Close()
	}
	return p.f.Close()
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
