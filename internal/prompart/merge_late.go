package prompart

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/prom"
)

// Late rows are ordinal-ordered, like the canonical index. Keep only the
// next sidecar entry while walking the index.
type archiveLateRows struct {
	f       *os.File
	read    *io.LimitedReader
	hash    hash.Hash
	in      *bufio.Reader
	frames  *partFrameReader
	ref     blob
	rows    uint64
	next    uint64 // One-based row ordinal, or zero at EOF.
	samples prom.LateSamples
}

func openArchiveLateRows(ctx context.Context, root *os.Root, rows uint64, ref blob) (_ *archiveLateRows, err error) {
	f, err := root.Open(ref.Name)
	if err != nil {
		return nil, err
	}
	l := &archiveLateRows{
		f: f, ref: ref, rows: rows, hash: sha256.New(),
		read: &io.LimitedReader{R: indexContextReader{ctx, f}, N: int64(ref.Bytes) + 1},
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.close())
		}
	}()
	var in io.Reader = io.TeeReader(l.read, l.hash)
	var magic [len(floatLateMagic)]byte
	if _, err := io.ReadFull(in, magic[:]); err != nil {
		return nil, errors.Join(errFloatLate, err)
	}
	switch string(magic[:]) {
	case floatLateMagicV1:
	case floatLateMagic:
		l.frames, err = newPartFrameReader(in)
		if err != nil {
			return nil, err
		}
		in = l.frames
	default:
		return nil, errFloatLate
	}
	l.in = bufio.NewReader(in)
	if err := l.advance(); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *archiveLateRows) advance() error {
	gap, err := binary.ReadUvarint(l.in)
	if errors.Is(err, io.EOF) && l.next != 0 && l.read.N == 1 && bytes.Equal(l.hash.Sum(nil), l.ref.SHA256[:]) {
		l.next, l.samples = 0, prom.LateSamples{}
		return nil
	}
	if err != nil || gap == 0 || gap > l.rows-l.next || gap > math.MaxInt-l.next {
		return errors.Join(errFloatLate, err)
	}
	l.next += gap
	length, err := binary.ReadUvarint(l.in)
	if err != nil || length == 0 || length > math.MaxInt {
		return errors.Join(errFloatLate, err)
	}
	if l.frames != nil {
		l.samples, err = readFloatLateV2Row(l.in, length)
	} else {
		if remaining := l.read.N - 1 + int64(l.in.Buffered()); remaining < 0 || length > uint64(remaining) {
			return errFloatLate
		}
		l.samples, err = readFloatLateV1Samples(l.in, length)
	}
	if err != nil {
		return errors.Join(errFloatLate, err)
	}
	return nil
}

func (l *archiveLateRows) at(ordinal int) (prom.LateSamples, error) {
	if uint64(ordinal)+1 != l.next {
		return prom.LateSamples{}, nil
	}
	samples := l.samples
	return samples, l.advance()
}

func (l *archiveLateRows) close() error {
	if l.frames != nil {
		l.frames.dec.Close()
	}
	return l.f.Close()
}
