package prompart

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// SparseFrameCacheBytes is the per-reader heap budget for sparse sample frames.
const SparseFrameCacheBytes = 32 << 20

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

	remote *s3FrameObject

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
		p, err := openPart(s.part, s.digest)
		if err != nil {
			return nil, err
		}
		full, err := openFullIndex(ctx, s.part, p, s.digest, s.indexed, s.cache)
		err = errors.Join(err, p.close())
		if err != nil {
			return nil, errors.Join(err, full.mapped.close())
		}
		full.data, full.s3Data, full.frames = source.data, source.s3Data, source.frames
		full.frameDigests = source.frameDigests
		s.full = &full
	}
	return s.full, ctx.Err()
}

// A remote selector only scans authenticated spans. Large matches are
// delivered in bounded batches under the same query accounting.
func (p *sealedPart) visitQueryParts(ctx context.Context, plan selectPlan, visit func(*sealedPart) error) error {
	if p.floatLazy != nil {
		part, err := p.floatLazy.open(ctx, p.desc)
		if err != nil {
			return err
		}
		return visit(part)
	}
	if p.sparse == nil {
		return visit(p)
	}
	metric := metricMatcher(plan.matchers)
	if p.sparse.remote != nil {
		return p.visitSparseViews(ctx, metric, plan, visit)
	}
	if exactMetric(metric) {
		err := p.visitSparseViews(ctx, metric, plan, visit)
		if !errors.Is(err, errSparseFallback) {
			return err
		}
	}
	full, err := p.sparse.fullIndex(ctx, p)
	if err != nil {
		return err
	}
	return visit(full)
}

func (p *sealedPart) visitSparseViews(ctx context.Context, metric *labels.Matcher, plan selectPlan, visit func(*sealedPart) error) error {
	s := p.sparse
	cache := s.cache.sparsePostings
	cacheKey := postingsKey{s, plan.postingsID}
	if cache != nil {
		if hit, ok := cache.get(cacheKey); ok {
			if err := ctx.Err(); err != nil {
				return err
			}
			return visit(hit.view)
		}
	}

	filter := plan.fastRows || s.remote != nil
	empty := sealedPart{desc: p.desc, data: p.data, s3Data: p.s3Data, frames: p.frames, frameDigests: p.frameDigests, matched: filter}
	view := empty
	spans := s.directory.spans(metric)
	if s.remote == nil {
		var rows uint64
		for i := range spans {
			rows += uint64(spans[i].rows)
			if rows > maxSparseRows {
				return errSparseFallback
			}
		}
	}
	if len(spans) != 0 {
		stream := sparseStream{ctx: ctx, part: s, cache: s.cache.sparseFrames, budget: plan.s3Reads}
		defer stream.close()
		reader := bufio.NewReaderSize(&stream, 4096)
		var scratch sourceRowKeyScratch
		builder := labels.NewScratchBuilder(16)
		var terms, prefixes []sparseFilterTerm
		if s.directory.filtered {
			terms = sparseFilterTerms(plan.matchers, false)
		}
		if s.directory.prefixes {
			prefixes = sparseFilterTerms(plan.matchers, true)
		}
		i := 0
		for i < len(spans) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !spans[i].matches(terms, prefixes) {
				i++
				continue
			}
			// Adjacent surviving groups can be read through one coalesced window.
			end := i + 1
			for end < len(spans) && spans[end-1].end == spans[end].index && spans[end].matches(terms, prefixes) {
				end++
			}
			stream.pos, stream.end = spans[i].index, spans[end-1].end
			stream.ahead, stream.terms, stream.prefixes = spans[end:], terms, prefixes
			reader.Reset(&stream)
			offset := spans[i].data
			for ; i < end; i++ {
				for range spans[i].rows {
					if err := ctx.Err(); err != nil {
						return err
					}
					if filter {
						if err := scratch.readBuffered(reader); err != nil {
							return err
						}
						wrongMetric := exactMetric(metric) && scratch.value(prom.NameLabel) != metric.Value
						match := !wrongMetric && scratch.matches(plan.matchers)
						var key labels.Labels
						if match {
							key = scratch.labels(&builder)
						}
						record, err := readSparseRun(reader, s.desc, &offset)
						if err != nil {
							return err
						}
						if wrongMetric {
							return errSparseIndex
						}
						if !match {
							continue
						}
						if len(view.keys) == maxSparseRows {
							if err := visit(&view); err != nil {
								return err
							}
							view = empty
							cache = nil
						}
						view.keys = append(view.keys, key)
						view.runs = append(view.runs, record)
						continue
					}
					key, run, err := readSparseRow(reader, s.desc, &offset)
					if err != nil {
						return err
					}
					if key.Get(prom.NameLabel) != metric.Value {
						return errSparseIndex
					}
					view.keys = append(view.keys, key)
					view.runs = append(view.runs, run)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cache != nil {
		bytes := int64(unsafe.Sizeof(view)) + int64(cap(view.keys))*int64(unsafe.Sizeof(labels.Labels{})) +
			int64(cap(view.runs))*int64(unsafe.Sizeof(run{}))
		for _, key := range view.keys {
			bytes += int64(key.ByteSize()) + 16 // Account for backing storage and rounding.
		}
		cache.put(cacheKey, postingsResult{view: &view}, bytes)
	}
	return visit(&view)
}

func (s *sparseSpan) matches(terms, prefixes []sparseFilterTerm) bool {
	return s.filter.matches(terms) && s.prefix.matches(prefixes)
}

func exactMetric(metric *labels.Matcher) bool {
	return metric != nil && metric.Type == labels.MatchEqual && metric.Value != ""
}

func (d *sparseDirectory) spans(metric *labels.Matcher) []sparseSpan {
	if exactMetric(metric) {
		return d.postings[metric.Value]
	}
	var spans []sparseSpan
	for name, matched := range d.postings {
		if metric == nil || metric.Matches(name) {
			spans = append(spans, matched...)
		}
	}
	slices.SortFunc(spans, func(a, b sparseSpan) int {
		return cmp.Compare(a.index, b.index)
	})
	return spans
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
	ctx        context.Context
	part       *sparsePart
	cache      *byteCache[blockKey, []byte]
	pos        uint64
	end        uint64
	current    uint64
	raw        []byte
	misses     int
	decoder    *partFrameReader
	budget     s3QueryBudget
	ahead      []sparseSpan
	terms      []sparseFilterTerm
	prefixes   []sparseFilterTerm
	fetched    []s3FrameResult
	fetchedIDs [s3BatchFrames]uint64
	next       int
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

// Fetch the current span and nearby surviving spans together. The range
// reader applies the same gap and byte limits used for data reads.
func (s *sparseStream) fetchRemoteFrames(first uint64) {
	ids := appendSparseFrameIDs(s.fetchedIDs[:0], first, s.end)
	for i := range s.ahead {
		if len(ids) == cap(ids) {
			break
		}
		span := &s.ahead[i]
		last := ids[len(ids)-1]
		start := span.index / dataBlockSize
		if s.budget == nil && start > last && s.part.remote.frame(start).offset-s.part.remote.frame(last).end > s3RangeGap {
			break
		}
		if span.matches(s.terms, s.prefixes) {
			ids = appendSparseFrameIDs(ids, max(start, last+1), span.end)
		}
	}
	s.fetched = s.part.remote.readFrames(s.ctx, s.budget, ids)
	s.next = 0
}

func appendSparseFrameIDs(ids []uint64, first, endOffset uint64) []uint64 {
	end := min((endOffset-1)/dataBlockSize+1, first+uint64(cap(ids)-len(ids)))
	for i := first; i < end; i++ {
		ids = append(ids, i)
	}
	return ids
}

func (s *sparseStream) readRemoteFrame(i uint64, key blockKey) ([]byte, error) {
	for s.next < len(s.fetched) && s.fetchedIDs[s.next] < i {
		s.next++
	}
	if s.next == len(s.fetched) || s.fetchedIDs[s.next] != i {
		s.fetchRemoteFrames(i)
	}
	result := s.fetched[s.next]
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
	size := min(uint64(dataBlockSize), s.part.directory.rawBytes-i*dataBlockSize)
	if len(result.data) < 8 {
		return nil, fmt.Errorf("%w: %w", ErrS3Corrupt, errSparseIndex)
	}
	stored, declared, err := decodeFrameHeader(result.data[:8])
	if err != nil || int(stored) != len(result.data)-8 || uint64(declared) != size {
		return nil, fmt.Errorf("%w: %w", ErrS3Corrupt, errSparseIndex)
	}
	raw, err := s.decoder.dec.DecodeAll(result.data[8:], make([]byte, 0, size))
	if err != nil || uint64(len(raw)) != size {
		return nil, fmt.Errorf("%w: %w", ErrS3Corrupt, errSparseIndex)
	}
	if s.cache != nil {
		s.cache.put(key, raw, int64(len(raw)))
	}
	return raw, nil
}
