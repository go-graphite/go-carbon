package prompart

import (
	"context"
	"errors"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"google.golang.org/protobuf/encoding/protowire"
)

// queryAccounting is local to one request. Selects count distinct label sets,
// source chunks in the requested window, and fetched samples before the merge.
type queryAccounting struct {
	limits        prom.QueryLimits
	uniqueRows    bool
	seriesCount   int64
	series        map[string]labels.Labels
	key           []byte
	chunks        int64
	samples       int64
	chunkBytes    int64
	maxChunkBytes int64
	memory        *selectmem.Lease
	memoryContext context.Context
	memoryBytes   int64
}

func (a *queryAccounting) addSeries(key labels.Labels) error {
	if a.limits.MaxFetchedSeries == 0 {
		return nil
	}
	if a.uniqueRows {
		return chargeQueryLimit(&a.seriesCount, 1, a.limits.MaxFetchedSeries, prom.FetchedSeriesLimit)
	}
	a.key = a.key[:0]
	key.Range(func(label labels.Label) {
		a.key = appendText(a.key, label.Name)
		a.key = appendText(a.key, label.Value)
	})
	if _, ok := a.series[string(a.key)]; ok {
		return nil
	}
	return a.recordSeries(key)
}

func (a *queryAccounting) recordSeries(key labels.Labels) error {
	if int64(len(a.series)) >= a.limits.MaxFetchedSeries {
		return &prom.QueryLimitError{Reason: prom.FetchedSeriesLimit, Limit: a.limits.MaxFetchedSeries}
	}
	if a.memory != nil {
		n := int64(len(a.key)) + int64(key.ByteSize()) + 64
		if err := a.memory.Charge(a.memoryContext, n); err != nil {
			return err
		}
		a.memoryBytes += n
	}
	if a.series == nil {
		a.series = make(map[string]labels.Labels)
	}
	a.series[string(a.key)] = key
	return nil
}

func (a *queryAccounting) releaseMemory() {
	a.series, a.key = nil, nil
	a.memory.Release(a.memoryBytes)
	a.memoryBytes = 0
}

// Charge metadata in source order before decoding samples. The series limit
// wins if this row crosses both metadata limits.
func (a *queryAccounting) addSourceRun(key labels.Labels, chunks int64) error {
	if err := a.addSeries(key); err != nil {
		return err
	}
	return a.addChunks(chunks)
}

func (a *queryAccounting) addChunks(n int64) error {
	return chargeQueryLimit(&a.chunks, n, a.limits.MaxFetchedChunks, prom.FetchedChunksLimit)
}

// Account for the original chunk's store-gateway protobuf representation.
func (a *queryAccounting) addChunkBytes(meta chunks.Meta) error {
	size := protowire.SizeTag(2) + protowire.SizeBytes(len(meta.Chunk.Bytes()))
	// The store-gateway enum has XOR as its default, so its encoding field is omitted.
	if meta.Chunk.Encoding() != chunkenc.EncXOR {
		size += protowire.SizeTag(1) + protowire.SizeVarint(uint64(meta.Chunk.Encoding()-1))
	}
	size = protowire.SizeTag(3) + protowire.SizeBytes(size)
	if meta.MinTime != 0 {
		size += protowire.SizeTag(1) + protowire.SizeVarint(uint64(meta.MinTime))
	}
	if meta.MaxTime != 0 {
		size += protowire.SizeTag(2) + protowire.SizeVarint(uint64(meta.MaxTime))
	}
	return chargeQueryLimit(&a.chunkBytes, int64(size), a.maxChunkBytes, prom.FetchedChunkBytesLimit)
}

func (a *queryAccounting) addSamples(n int64) error {
	return chargeQueryLimit(&a.samples, n, a.limits.MaxSamples, prom.FetchedSamplesLimit)
}

// acceptBatch atomically adds totals from a successful batch of disjoint rows.
func (a *queryAccounting) acceptBatch(batch *queryAccounting) bool {
	if batch.seriesCount > a.limits.MaxFetchedSeries-a.seriesCount ||
		batch.chunks > a.limits.MaxFetchedChunks-a.chunks ||
		batch.samples > a.limits.MaxSamples-a.samples ||
		batch.chunkBytes > a.maxChunkBytes-a.chunkBytes {
		return false
	}
	a.seriesCount += batch.seriesCount
	a.chunks += batch.chunks
	a.samples += batch.samples
	a.chunkBytes += batch.chunkBytes
	return true
}

func chargeQueryLimit(total *int64, n, limit int64, reason string) error {
	if limit == 0 {
		return nil
	}
	if n > limit-*total {
		return &prom.QueryLimitError{Reason: reason, Limit: limit}
	}
	*total += n
	return nil
}

// HeadQueryLimitError identifies a rejection from writable owner data. Sealed
// source blocks keep their original store-side error classification.
type HeadQueryLimitError struct {
	*prom.QueryLimitError
	BothSources bool
}

func (e *HeadQueryLimitError) Unwrap() error { return e.QueryLimitError }

func markHeadQueryLimit(err error) error {
	var limit *prom.QueryLimitError
	if errors.As(err, &limit) {
		return &HeadQueryLimitError{QueryLimitError: limit}
	}
	return err
}

// A store rejection can arrive before the head scan. For an overlapping
// writable head, check only the rejected quota using the source chunk view.
func (r *Reader) classifyBlockLimit(ctx context.Context, err error, plan selectPlan, head []sealedBlock) error {
	var limit *prom.QueryLimitError
	if plan.labelsOnly || !errors.As(err, &limit) ||
		!r.ownerSourceExceeds(ctx, head, plan, limit) {
		return err
	}
	return &HeadQueryLimitError{
		QueryLimitError: limit,
		BothSources:     limit.Reason == prom.FetchedChunkBytesLimit,
	}
}

func (r *Reader) ownerSourceExceeds(ctx context.Context, blocks []sealedBlock, plan selectPlan, limit *prom.QueryLimitError) bool {
	var accounting queryAccounting
	switch limit.Reason {
	case prom.FetchedSeriesLimit:
		accounting.limits.MaxFetchedSeries = limit.Limit
	case prom.FetchedChunksLimit:
		accounting.limits.MaxFetchedChunks = limit.Limit
	case prom.FetchedChunkBytesLimit:
		accounting.maxChunkBytes = limit.Limit
	default:
		return false
	}
	if !slices.ContainsFunc(blocks, plan.matchesBlock) {
		return false
	}
	plan.sourceChunks = true
	err := r.selectOwnerSourceChunks(ctx, blocks, plan, &accounting, nil)
	var rejection *prom.QueryLimitError
	return errors.As(err, &rejection) && rejection.Reason == limit.Reason
}

func markMatchingHeadLimit(err error, plan selectPlan, head []sealedBlock) error {
	for _, block := range head {
		if plan.matchesBlock(block) {
			return markHeadQueryLimit(err)
		}
	}
	return err
}
