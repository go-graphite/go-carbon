package mimirblocks

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func TestLookupCacheBudget(t *testing.T) {
	cache := lookupCache[int, string]{limit: 2 * (lookupEntryOverhead + 4)}
	cache.put(1, "one!", 4)
	cache.put(2, "two!", 4)
	cache.get(1)
	cache.put(3, "tri!", 4)
	cache.put(4, "big!", cache.limit+1)
	if _, ok := cache.get(2); ok || cache.used != cache.limit || len(cache.entries) != 2 {
		t.Fatalf("eviction: %#v, used=%d", cache.entries, cache.used)
	}
	if value, ok := cache.get(1); !ok || value != "one!" {
		t.Fatalf("recent lookup: %q, %t", value, ok)
	}
}

type countedIndex struct {
	blockIndex
	refs          []storage.SeriesRef
	label         string
	err           error
	seriesReads   int
	postingsReads int
}

func (i *countedIndex) Postings(context.Context, string, ...string) (index.Postings, error) {
	i.postingsReads++
	return index.NewListPostings(i.refs), nil
}

func (i *countedIndex) Series(_ context.Context, _ storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta) error {
	i.seriesReads++
	if i.err != nil {
		return i.err
	}
	builder.Reset()
	builder.Add("__name__", i.label)
	if metas != nil {
		*metas = append((*metas)[:0], chunks.Meta{Ref: 1, MinTime: 1, MaxTime: 2})
	}
	return nil
}

// spec: The Mimir lookup cache holds the repeated visit fixture to 4 series reads and 2 postings reads.
func TestPerfLookupCacheVisitParity(t *testing.T) {
	newBlock := func(source *countedIndex) *Block {
		return &Block{min: 0, max: 10, index: source, stones: tombstones.NewMemTombstones()}
	}
	type series struct {
		name  string
		chunk chunks.Meta
	}
	visit := func(block *Block, withChunks bool) (got []series, err error) {
		err = block.Visit(t.Context(), nil, withChunks, func(key labels.Labels, metas []chunks.Meta, _ tombstones.Intervals) error {
			entry := series{name: key.Get("__name__")}
			if len(metas) != 0 {
				entry.chunk = metas[0]
				metas[0].Ref = 99 // A callback only borrows its own scratch slice.
			}
			got = append(got, entry)
			return nil
		})
		return got, err
	}
	source := &countedIndex{refs: []storage.SeriesRef{1, 2}, label: "sample"}
	block := newBlock(source)
	want, err := visit(block, true)
	if err != nil {
		t.Fatal(err)
	}
	// Each mount owns its cache, so a new or reopened block falls back to
	// the source even when it contains the same series references.
	otherSource := &countedIndex{refs: source.refs, label: "next"}
	other := newBlock(otherSource)
	CacheIndexLookups([]*Block{block, other}, 64<<10)
	for range 2 {
		if got, err := visit(block, true); err != nil || !slices.Equal(got, want) {
			t.Fatalf("cached visit = %v, %v, want %v", got, err, want)
		}
	}
	if source.seriesReads != 4 || source.postingsReads != 2 {
		t.Fatalf("went back to source: %d series reads, %d postings reads", source.seriesReads, source.postingsReads)
	}
	if got, err := visit(block, false); err != nil || len(got) != 2 || got[0].chunk.Ref != 0 {
		t.Fatalf("labels-only visit = %v, %v", got, err)
	}
	bad := errors.New("damaged source record")
	otherSource.err = bad
	if _, err := visit(other, true); !errors.Is(err, bad) {
		t.Fatalf("corrupt read returned %v", err)
	}
	otherSource.err = nil
	if got, err := visit(other, true); err != nil || len(got) != 2 || got[0].name != "next" {
		t.Fatalf("source recovery = %v, %v", got, err)
	}
	reopened := newBlock(&countedIndex{refs: source.refs, label: "reopened"})
	CacheIndexLookups([]*Block{reopened}, 64<<10)
	if got, err := visit(reopened, true); err != nil || len(got) != 2 || got[0].name != "reopened" {
		t.Fatalf("reopened visit = %v, %v", got, err)
	}
}

func TestLookupCacheStreamsLargePostings(t *testing.T) {
	refs := make([]storage.SeriesRef, maxCachedRefs+19)
	for n := range refs {
		refs[n] = storage.SeriesRef(n + 1)
	}
	source := &countedIndex{refs: refs, label: "sample"}
	block := &Block{index: source}
	CacheIndexLookups([]*Block{block}, 1<<20)
	visited := 0
	err := block.Visit(t.Context(), nil, false, func(labels.Labels, []chunks.Meta, tombstones.Intervals) error {
		visited++
		return nil
	})
	if err != nil || visited != len(refs) || source.seriesReads != len(refs) || len(block.lookups.postings.entries) != 0 {
		t.Fatalf("streamed %d of %d references, %d reads, err=%v", visited, len(refs), source.seriesReads, err)
	}
}

func TestLookupCacheS3Restart(t *testing.T) {
	root := t.TempDir()
	s3TestBlock(t, filepath.Join(root, "examples", "history"), "sample")
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{Client: endpoint.Client, Bucket: "examples", Prefix: "history", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, PageCacheBytes: 4 * pageBytes,
		DiskPageCacheBytes: 1 << 20,
	}
	query := func(block *Block) []string {
		t.Helper()
		var names []string
		err := block.Visit(t.Context(), nil, false, func(set labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
			names = append(names, set.Get("__name__"))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	for _, budget := range []int64{0, 64 << 10} {
		blocks, err := OpenS3Blocks(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		CacheIndexLookups(blocks, budget)
		for range 2 {
			if got := query(blocks[0]); !slices.Equal(got, []string{"sample"}) {
				t.Fatalf("budget=%d, labels=%v", budget, got)
			}
		}
		if err := closeBlocks(blocks); err != nil {
			t.Fatal(err)
		}
	}
}
