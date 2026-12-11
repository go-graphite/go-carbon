package prompart

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

const sparseFrameCacheBytes = 32 << 20

// Keep expensive sparse expansions bounded before using the full reader.
const (
	maxSparseRows   = 16 << 10
	maxSparseMisses = 48
)

var errSparseFallback = errors.New("sparse selection exceeds its read budget")

// The part owns the canonical descriptor, lazy full index, and its open
// directory until Reader.Close has drained both kinds of query.
type sparsePart struct {
	directory   sparseDirectory
	part        *os.Root
	canonical   *os.File
	desc        partDescriptor
	digest      v2part.Digest
	cache       localIndexCache
	indexed     bool
	first, last labels.Labels

	openGate chan struct{}
	full     *sealedPart
}

func (s *sparsePart) close() error {
	var err error
	if s.full != nil {
		err = s.full.mapped.close()
	}
	return errors.Join(err, s.canonical.Close(), s.part.Close())
}

func (s *sparsePart) fullIndex(ctx context.Context, data *os.File, frames []int64) (*sealedPart, error) {
	select {
	case s.openGate <- struct{}{}:
		defer func() { <-s.openGate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.full == nil {
		p, err := openPart(s.part, s.digest)
		if err != nil {
			return nil, err
		}
		full, err := openFullIndex(ctx, s.part, p, s.digest, s.indexed, s.cache)
		if err = errors.Join(err, p.close()); err != nil {
			return nil, errors.Join(err, full.mapped.close())
		}
		full.data, full.frames = data, frames
		s.full = &full
	}
	return s.full, ctx.Err()
}

// queryPart resolves the sparse view before any result or limit accounting
// is published. Only the budget and unsupported matcher shape fall back.
func (p *sealedPart) queryPart(ctx context.Context, plan selectPlan) (*sealedPart, error) {
	if p.sparse == nil {
		return p, nil
	}
	metric := metricMatcher(plan.matchers)
	if metric != nil && metric.Type == labels.MatchEqual && metric.Value != "" {
		view, err := p.sparseView(ctx, metric.Value, plan)
		if !errors.Is(err, errSparseFallback) {
			return view, err
		}
	}
	return p.sparse.fullIndex(ctx, p.data, p.frames)
}

func (p *sealedPart) sparseView(ctx context.Context, metric string, plan selectPlan) (*sealedPart, error) {
	s := p.sparse
	view := &sealedPart{desc: p.desc, data: p.data, frames: p.frames, matched: plan.fastRows}
	spans := s.directory.postings[metric]
	var rows uint64
	for _, span := range spans {
		rows += uint64(span.rows)
		if rows > maxSparseRows {
			return nil, errSparseFallback
		}
	}
	stream := sparseStream{ctx: ctx, part: s, cache: s.cache.sparseFrames}
	defer stream.close()
	reader := bufio.NewReaderSize(&stream, 4096)
	var scratch sourceRowKeyScratch
	var builder labels.ScratchBuilder
	if plan.fastRows {
		builder = labels.NewScratchBuilder(16)
	}
	for _, span := range spans {
		stream.pos = span.index
		reader.Reset(&stream)
		offset := span.data
		for range span.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if plan.fastRows {
				if err := scratch.read(reader); err != nil {
					return nil, err
				}
				record, err := readSparseRun(reader, s.desc, &offset)
				if err != nil {
					return nil, err
				}
				if scratch.value(prom.NameLabel) != metric {
					return nil, errSparseIndex
				}
				if scratch.matches(plan.matchers) {
					view.keys = append(view.keys, scratch.labels(&builder))
					view.runs = append(view.runs, record)
				}
				continue
			}
			key, run, err := readSparseRow(reader, s.desc, &offset)
			if err != nil {
				return nil, err
			}
			if key.Get(prom.NameLabel) != metric {
				return nil, errSparseIndex
			}
			view.keys = append(view.keys, key)
			view.runs = append(view.runs, run)
		}
	}
	return view, ctx.Err()
}

func readSparseRow(reader rowKeyReader, desc partDescriptor, offset *uint64) (labels.Labels, run, error) {
	key, err := readSourceRowKey(reader)
	if err != nil {
		return labels.EmptyLabels(), run{}, err
	}
	r, err := readSparseRun(reader, desc, offset)
	return key, r, err
}

func readSparseRun(reader rowKeyReader, desc partDescriptor, offset *uint64) (run, error) {
	r, err := readRunIndex(reader, offset, desc.DataRawBytes)
	if err == nil && (r.MinMS < desc.SourceBounds.MinTime || r.MaxMS >= desc.SourceBounds.MaxTime) {
		err = errSparseIndex
	}
	return r, err
}

func (s *sparsePart) readBoundaries(ctx context.Context) error {
	if s.desc.SourceRows == 0 {
		return nil
	}
	stream := sparseStream{ctx: ctx, part: s, pos: s.directory.first.index}
	defer stream.close()
	reader := bufio.NewReaderSize(&stream, 4096)
	firstOffset := s.directory.first.data
	first, _, err := readSparseRow(reader, s.desc, &firstOffset)
	if err != nil {
		return err
	}
	stream.pos = s.directory.last.index
	reader.Reset(&stream)
	lastOffset := s.directory.last.data
	last, _, err := readSparseRow(reader, s.desc, &lastOffset)
	if err != nil {
		return err
	}
	if lastOffset != s.desc.DataRawBytes || labels.Compare(first, last) > 0 {
		return errSparseIndex
	}
	s.first, s.last = first, last
	return nil
}

// The cache owns authenticated decoded frames. On a miss, read through the
// pinned canonical descriptor and verify the exact bytes before decoding.
type sparseStream struct {
	ctx     context.Context
	part    *sparsePart
	cache   *byteCache[blockKey, []byte]
	pos     uint64
	current uint64
	raw     []byte
	misses  int
	decoder *partFrameReader
}

func (s *sparseStream) close() {
	if s.decoder != nil {
		s.decoder.dec.Close()
	}
}

func (s *sparseStream) Read(b []byte) (int, error) {
	if s.pos >= s.part.directory.rawBytes {
		return 0, io.EOF
	}
	frame, offset := s.pos/dataBlockSize, s.pos%dataBlockSize
	if s.raw == nil || s.current != frame {
		raw, err := s.readFrame(frame)
		if err != nil {
			return 0, err
		}
		s.raw, s.current = raw, frame
	}
	n := copy(b, s.raw[offset:])
	s.pos += uint64(n)
	return n, nil
}

func (s *sparseStream) readFrame(i uint64) ([]byte, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	key := blockKey{s.part.desc.Files[1].SHA256, i}
	if s.cache != nil {
		if raw, ok := s.cache.get(key); ok {
			return raw, nil
		}
	}
	if s.misses == maxSparseMisses {
		return nil, errSparseFallback
	}
	s.misses++
	if s.decoder == nil {
		var err error
		s.decoder, err = newPartFrameReader(nil)
		if err != nil {
			return nil, err
		}
	}
	d := &s.part.directory
	frame := d.frames[i]
	payload := s.decoder.buf[:frame.size]
	if _, err := s.part.canonical.ReadAt(payload, frame.offset); err != nil {
		return nil, err
	}
	if sha256.Sum256(payload) != frame.digest {
		return nil, errSparseIndex
	}
	size := min(uint64(dataBlockSize), d.rawBytes-i*dataBlockSize)
	raw, err := s.decoder.dec.DecodeAll(payload, make([]byte, 0, size))
	if err != nil || uint64(len(raw)) != size {
		return nil, errSparseIndex
	}
	if s.cache != nil {
		s.cache.put(key, raw, int64(cap(raw)))
	}
	return raw, nil
}
