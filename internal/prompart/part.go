package prompart

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/value"
)

const (
	floatDataMagic  = "GCPR-F01"
	floatIndexMagic = "GCPIDXF1"
	sampleBytes     = 16
	partIOBuffer    = 256 << 10
)

type sample struct {
	Timestamp int64
	Value     float64
}

type run struct {
	Offset, Bytes uint64
	MinMS, MaxMS  int64
}

// partBuilder seals runs in source index order. Sample bytes and the run
// directory are streamed separately so only the current row is in memory.
type partBuilder struct {
	data, index *partObject
	desc        partDescriptor
	row         []byte
}

func (b *partBuilder) addRow(labels []prom.Label, samples []sample) error {
	if len(samples) == 0 {
		return nil
	}
	r := run{b.data.n, uint64(len(samples)) * sampleBytes, samples[0].Timestamp, samples[len(samples)-1].Timestamp}
	if b.desc.Series == 0 {
		b.desc.MinMS, b.desc.MaxMS = r.MinMS, r.MaxMS
	} else {
		b.desc.MinMS = min(b.desc.MinMS, r.MinMS)
		b.desc.MaxMS = max(b.desc.MaxMS, r.MaxMS)
	}

	for _, s := range samples {
		if value.IsStaleNaN(s.Value) {
			b.desc.Stale++
		}
		raw := b.data.AvailableBuffer()
		var pair [sampleBytes]byte
		binary.LittleEndian.PutUint64(pair[:8], uint64(s.Timestamp))
		binary.LittleEndian.PutUint64(pair[8:], math.Float64bits(s.Value))
		if _, err := b.data.Write(append(raw, pair[:]...)); err != nil {
			return err
		}
	}
	b.desc.Series++
	b.desc.Samples += uint64(len(samples))
	b.row = appendRow(b.row[:0], labels, r)
	_, err := b.index.Write(b.row)
	return err
}

func appendText(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func appendRow(b []byte, labels []prom.Label, r run) []byte {
	b = binary.AppendUvarint(b, uint64(len(labels)))
	for _, label := range labels {
		b = appendText(b, label.Name)
		b = appendText(b, label.Value)
	}
	b = binary.AppendUvarint(b, r.Offset)
	b = binary.AppendUvarint(b, r.Bytes)
	b = binary.AppendVarint(b, r.MinMS)
	return binary.AppendVarint(b, r.MaxMS)
}

type partObject struct {
	*bufio.Writer
	f    *os.File
	hash hash.Hash
	n    uint64
}

func createPartObject(root *os.Root, name, magic string) (*partObject, error) {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	o := &partObject{Writer: bufio.NewWriterSize(io.MultiWriter(f, h), partIOBuffer), f: f, hash: h}
	if _, err := o.Write([]byte(magic)); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return o, nil
}

func (o *partObject) Write(p []byte) (int, error) {
	n, err := o.Writer.Write(p)
	o.n += uint64(n)
	return n, err
}

func (o *partObject) seal(name string) (blob, error) {
	if err := o.Flush(); err != nil {
		return blob{}, fmt.Errorf("flush %s: %w", name, err)
	}
	if err := filesync.File(o.f); err != nil {
		return blob{}, err
	}
	var f blob
	f.Name, f.Bytes = name, o.n
	o.hash.Sum(f.SHA256[:0])
	return f, nil
}
