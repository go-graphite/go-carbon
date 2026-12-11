package prompart

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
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

	remote         *s3FrameObject
	openRemoteFull func(context.Context) (sealedPart, error)

	openGate chan struct{}
	full     *sealedPart
}

func (s *sparsePart) close() error {
	var err error
	if s.full != nil {
		err = s.full.mapped.close()
	}
	if s.remote != nil {
		return err
	}
	return errors.Join(err, s.canonical.Close(), s.part.Close())
}

func (s *sparsePart) fullIndex(ctx context.Context, source *sealedPart) (*sealedPart, error) {
	select {
	case s.openGate <- struct{}{}:
		defer func() { <-s.openGate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.full == nil {
		var full sealedPart
		var err error
		if s.remote != nil {
			full, err = s.openRemoteFull(ctx)
		} else {
			p, openErr := openPart(s.part, s.digest)
			if openErr != nil {
				return nil, openErr
			}
			full, err = openFullIndex(ctx, s.part, p, s.digest, s.indexed, s.cache)
			err = errors.Join(err, p.close())
		}
		if err != nil {
			return nil, errors.Join(err, full.mapped.close())
		}
		full.data, full.s3Data, full.frames = source.data, source.s3Data, source.frames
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
	return p.sparse.fullIndex(ctx, p)
}

func (p *sealedPart) sparseView(ctx context.Context, metric string, plan selectPlan) (*sealedPart, error) {
	s := p.sparse
	filter := plan.fastRows || s.remote != nil
	view := &sealedPart{desc: p.desc, data: p.data, s3Data: p.s3Data, frames: p.frames, matched: filter}
	spans := s.directory.postings[metric]
	if s.remote == nil {
		var rows uint64
		for _, span := range spans {
			rows += uint64(span.rows)
			if rows > maxSparseRows {
				return nil, errSparseFallback
			}
		}
	}
	stream := sparseStream{ctx: ctx, part: s, cache: s.cache.sparseFrames, budget: plan.s3Reads}
	defer stream.close()
	reader := bufio.NewReaderSize(&stream, 4096)
	var scratch sourceRowKeyScratch
	var builder labels.ScratchBuilder
	if filter {
		builder = labels.NewScratchBuilder(16)
	}
	for _, span := range spans {
		stream.pos, stream.end = span.index, span.end
		reader.Reset(&stream)
		offset := span.data
		for range span.rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if filter {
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
					if len(view.keys) == maxSparseRows {
						return nil, errSparseFallback
					}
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
	end     uint64
	current uint64
	raw     []byte
	misses  int
	decoder *partFrameReader
	budget  s3QueryBudget
	fetched []s3FrameResult
	first   uint64
}

func (s *sparseStream) close() {
	if s.decoder != nil {
		s.decoder.dec.Close()
	}
}

func (s *sparseStream) Read(b []byte) (int, error) {
	end := s.end
	if end == 0 {
		end = s.part.directory.rawBytes
	}
	if s.pos >= end {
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
	n := copy(b, s.raw[offset:min(uint64(len(s.raw)), offset+end-s.pos)])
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
	if s.part.remote != nil {
		return s.readRemoteFrame(i, key)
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

// Fetch a bounded window within the current metric span. Reuse the same
// coalescer and on-disk range cache as the data path. Decode only demanded
// frames so a corrupt prefetched frame outside the visited rows stays inert.
func (s *sparseStream) readRemoteFrame(i uint64, key blockKey) ([]byte, error) {
	if i < s.first || i-s.first >= uint64(len(s.fetched)) {
		var ids [s3BatchFrames]uint64
		end := min((s.end-1)/dataBlockSize+1, i+uint64(len(ids)))
		for j := i; j < end; j++ {
			ids[j-i] = j
		}
		s.fetched = s.part.remote.readFrames(s.ctx, s.budget, ids[:end-i])
		s.first = i
	}
	result := s.fetched[i-s.first]
	if result.err != nil {
		return nil, result.err
	}
	var err error
	if s.decoder == nil {
		s.decoder, err = newPartFrameReader(nil)
		if err != nil {
			return nil, err
		}
	}
	s.decoder.r = bytes.NewReader(result.data)
	size := min(uint64(dataBlockSize), s.part.directory.rawBytes-i*dataBlockSize)
	if err := s.decoder.nextFrame(); err != nil || uint64(len(s.decoder.raw)) != size {
		return nil, fmt.Errorf("%w: %w", ErrS3Corrupt, errSparseIndex)
	}
	raw := bytes.Clone(s.decoder.raw)
	if s.cache != nil {
		s.cache.put(key, raw, int64(len(raw)))
	}
	return raw, nil
}
