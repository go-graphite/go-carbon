package prompart

import (
	"github.com/go-graphite/go-carbon/internal/prom"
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
	series        map[string]struct{}
	key           []byte
	chunks        int64
	samples       int64
	chunkBytes    int64
	maxChunkBytes int64
}

func (a *queryAccounting) addSeries(key labels.Labels) error {
	if a.limits.MaxFetchedSeries == 0 {
		return nil
	}
	if a.uniqueRows {
		return chargeQueryLimit(&a.seriesCount, 1, a.limits.MaxFetchedSeries, prom.FetchedSeriesLimit)
	}
	if a.series == nil {
		a.series = make(map[string]struct{})
	}
	a.key = key.Bytes(a.key)
	if _, ok := a.series[string(a.key)]; ok {
		return nil
	}
	if int64(len(a.series)) >= a.limits.MaxFetchedSeries {
		return &prom.QueryLimitError{Reason: prom.FetchedSeriesLimit, Limit: a.limits.MaxFetchedSeries}
	}
	a.series[string(a.key)] = struct{}{}
	return nil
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
