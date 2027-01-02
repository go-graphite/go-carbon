package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// Hide the sparse planner so the full walk and postings algebra are the oracle.
type fullPostingsIndex struct{ blockIndex }

func TestSparseMatcherCandidates(t *testing.T) {
	root := t.TempDir()
	path := s3TestBlock(t, filepath.Join(root, "examples", "history"), "sample")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	series := []labels.Labels{
		labels.FromStrings("__name__", "sample"),
		labels.FromStrings("__name__", "sample", "host", ""),
		labels.FromStrings("__name__", "sample", "host", "AbC"),
		labels.FromStrings("__name__", "sample", "host", "end"),
		labels.FromStrings("__name__", "other", "host", "node-0257"),
	}
	for i := range 2 * postingStride {
		series = append(series, labels.FromStrings("__name__", "sample", "host", fmt.Sprintf("node-%04d", i)))
	}
	slices.SortFunc(series, labels.Compare)
	w, err := index.NewWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	symbols := map[string]struct{}{}
	for _, ls := range series {
		ls.Range(func(l labels.Label) { symbols[l.Name], symbols[l.Value] = struct{}{}, struct{}{} })
	}
	var sortedSymbols []string
	for symbol := range symbols {
		sortedSymbols = append(sortedSymbols, symbol)
	}
	slices.Sort(sortedSymbols)
	for _, symbol := range sortedSymbols {
		if err := w.AddSymbol(symbol); err != nil {
			t.Fatal(err)
		}
	}
	for ref, ls := range series {
		if err := w.AddSeries(storage.SeriesRef(ref), ls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	fileBlocks, err := OpenBlocks(t.Context(), filepath.Join(root, "examples", "history"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := closeBlocks(fileBlocks); err != nil {
			t.Error(err)
		}
	})
	fileBlock := fileBlocks[0]
	CacheIndexLookups(fileBlocks, 1<<20)
	endpoint := s3fixture.Open(t, root)
	cfg := S3Config{Client: endpoint.Client, Bucket: "examples", Prefix: "history", CacheDir: t.TempDir(),
		HeaderCacheBytes: 64 << 10, PageCacheBytes: 4 * pageBytes}
	blocks, err := OpenS3Blocks(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := closeBlocks(blocks); err != nil {
			t.Error(err)
		}
	})
	if len(blocks) != 1 {
		t.Fatalf("got %d blocks, want 1", len(blocks))
	}
	block := blocks[0]
	oracle := &Block{index: fullPostingsIndex{block.index}}
	CacheIndexLookups(blocks, 1<<20)

	read := func(b *Block, ms []*labels.Matcher) []string {
		t.Helper()
		var result []string
		err := b.Visit(t.Context(), ms, false, func(ls labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
			result = append(result, ls.String())
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	m := func(typ labels.MatchType, value string) *labels.Matcher {
		return labels.MustNewMatcher(typ, "host", value)
	}
	metric := labels.MustNewMatcher(labels.MatchEqual, "__name__", "sample")
	for _, tc := range []struct {
		name     string
		matchers []*labels.Matcher
		count    int
	}{
		{"all", nil, 2*postingStride + 5},
		{"empty-equality", []*labels.Matcher{m(labels.MatchEqual, "")}, 2},
		{"not-empty", []*labels.Matcher{m(labels.MatchNotEqual, "")}, 2*postingStride + 3},
		{"all-regexp", []*labels.Matcher{metric, m(labels.MatchRegexp, ".*")}, 2*postingStride + 4},
		{"empty-alternation", []*labels.Matcher{metric, m(labels.MatchRegexp, "|node-0257")}, 3},
		{"negative-equality", []*labels.Matcher{metric, m(labels.MatchNotEqual, "node-0257")}, 2*postingStride + 3},
		{"negative-set", []*labels.Matcher{metric, m(labels.MatchNotRegexp, "node-0257|node-0258")}, 2*postingStride + 2},
		{"negative-prefix", []*labels.Matcher{m(labels.MatchNotRegexp, "node-025.")}, 2*postingStride - 6},
		{"positive-prefix", []*labels.Matcher{metric, m(labels.MatchRegexp, "node-025.")}, 10},
		{"prefix-crosses-anchor", []*labels.Matcher{m(labels.MatchRegexp, "node-0[245].*")}, 213},
		{"no-prefix-match", []*labels.Matcher{metric, m(labels.MatchRegexp, "zebra.*")}, 0},
		{"before-first-anchor", []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "oth.*")}, 1},
		{"anchored-alternation", []*labels.Matcher{metric, m(labels.MatchRegexp, "^(node-025[78]|end)$")}, 3},
		{"alternation-without-common-prefix", []*labels.Matcher{metric, m(labels.MatchRegexp, "node-025[78]|end")}, 3},
		{"alternation-with-common-prefix", []*labels.Matcher{metric, m(labels.MatchRegexp, "node-(025.|051.)")}, 12},
		{"fold-case", []*labels.Matcher{metric, m(labels.MatchRegexp, "(?i)abc.*")}, 1},
		{"optional-prefix", []*labels.Matcher{metric, m(labels.MatchRegexp, "(node-)?[a-z0-9]+")}, 2*postingStride + 1},
		{"suffix-only", []*labels.Matcher{metric, m(labels.MatchRegexp, ".*0257")}, 1},
		{"missing-name", []*labels.Matcher{metric, labels.MustNewMatcher(labels.MatchRegexp, "missing", "foo.*")}, 0},
		{"same-label", []*labels.Matcher{m(labels.MatchRegexp, "node-025."), m(labels.MatchNotEqual, "node-0257")}, 9},
		{"finite-same-label", []*labels.Matcher{metric, m(labels.MatchNotEqual, ""), m(labels.MatchRegexp, "node-0257|node-0258|end"), m(labels.MatchRegexp, ".*025.*"), m(labels.MatchNotEqual, "node-0258")}, 1},
		{"finite-contradiction", []*labels.Matcher{m(labels.MatchRegexp, "|end"), m(labels.MatchEqual, "node-0257")}, 0},
		{"finite-with-empty-alternative", []*labels.Matcher{metric, m(labels.MatchRegexp, "|node-0257"), m(labels.MatchNotEqual, "end")}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := read(oracle, tc.matchers)
			if len(want) != tc.count {
				t.Fatalf("full walk matched %d, want %d", len(want), tc.count)
			}
			for range 2 { // Also verify the cached candidate expansion.
				if got := read(block, tc.matchers); !slices.Equal(got, want) {
					t.Fatalf("sparse candidate walk matched %d, full walk matched %d", len(got), len(want))
				}
			}
			for range 2 {
				if got := read(fileBlock, tc.matchers); !slices.Equal(got, want) {
					t.Fatalf("file candidate walk matched %d, full walk matched %d", len(got), len(want))
				}
			}
			// Exercise the full postings path even when this fixture has a
			// small enough seed for the candidate planner.
			native, err := oracle.matchingPostings(t.Context(), tc.matchers)
			if err != nil {
				t.Fatal(err)
			}
			wantRefs, err := index.ExpandPostings(native)
			if err != nil {
				t.Fatal(err)
			}
			fallback, err := block.matchingPostings(t.Context(), tc.matchers)
			if err != nil {
				t.Fatal(err)
			}
			gotRefs, err := index.ExpandPostings(fallback)
			if err != nil || !slices.Equal(gotRefs, wantRefs) {
				t.Fatalf("sparse fallback = %v, %v, want %v", gotRefs, err, wantRefs)
			}
		})
	}

	sparse := block.index.(*sparseIndex)
	ms := []*labels.Matcher{metric, m(labels.MatchRegexp, ".*0257")}
	fileCandidates, check, err := fileBlock.matching(t.Context(), ms)
	if err != nil || fileCandidates == nil || !check {
		t.Fatalf("file candidate path = %v, check %t, err %v", fileCandidates, check, err)
	}
	fileRefs, err := index.ExpandPostings(fileCandidates)
	if err != nil || len(fileRefs) != 2*postingStride+4 {
		t.Fatalf("file candidate path returned %d refs before recheck, err %v", len(fileRefs), err)
	}
	candidates, err := sparse.candidatePostings(t.Context(), ms)
	if err != nil || candidates == nil {
		t.Fatalf("expected bounded candidate postings, got %v, %v", candidates, err)
	}
	refs, err := index.ExpandPostings(candidates)
	if err != nil || len(refs) != 2*postingStride+4 {
		t.Fatalf("expected metric postings before the suffix recheck, got %d references, %v", len(refs), err)
	}
	// A sparse candidate lookup must cache only the verified results,
	// even when most of the seed is rejected by a deferred matcher.
	filtered := &Block{index: sparse}
	CacheIndexLookups([]*Block{filtered}, 1<<20)
	stop := errors.New("stop visit")
	err = filtered.Visit(t.Context(), ms, false, func(labels.Labels, []chunks.Meta, tombstones.Intervals) error {
		return stop
	})
	if !errors.Is(err, stop) || len(filtered.lookups.postings.entries) != 0 {
		t.Fatalf("interrupted visit: err=%v, cached postings=%d", err, len(filtered.lookups.postings.entries))
	}
	want := read(oracle, ms)
	for range 2 {
		if got := read(filtered, ms); !slices.Equal(got, want) {
			t.Fatalf("filtered cache visit: got %v, want %v", got, want)
		}
	}
	postings, check, pending, err := filtered.visitPostings(t.Context(), ms)
	if err != nil || check || pending.block != nil {
		t.Fatalf("filtered postings cache miss: pending=%v, err=%v", pending.block != nil, err)
	}
	saved, err := index.ExpandPostings(postings)
	if err != nil || len(saved) != len(want) || len(filtered.lookups.series.entries) != len(want) {
		t.Fatalf("retained %d references and %d label sets, want %d, err=%v",
			len(saved), len(filtered.lookups.series.entries), len(want), err)
	}

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := sparse.candidatePostings(cancelled, ms); err == nil {
		t.Fatalf("candidate lookup returned %v after cancellation", err)
	}
	var walked []string
	if err := sparse.walkPostings(t.Context(), "host", "node-025", false, func(value string, _ int64) error {
		walked = append(walked, value)
		return nil
	}); err != nil || len(walked) != 10 || !strings.HasPrefix(walked[0], "node-025") {
		t.Fatalf("prefix walk got %v, %v", walked, err)
	}
}

// spec: Mimir uses the exact-postings intersection when 2 candidates fit the limit and falls back when the limit is 1.
func TestPerfBoundedCandidatePostings(t *testing.T) {
	left := []storage.SeriesRef{1, 3, 5, 6, 9}
	right := []storage.SeriesRef{2, 3, 4, 6, 8}
	want := []storage.SeriesRef{3, 6}
	for _, limit := range []int{1, 2, 3} {
		postings := index.Intersect(index.NewListPostings(left), index.NewListPostings(right))
		got, err := boundedCandidatePostings(t.Context(), postings, limit)
		if err != nil {
			t.Fatal(err)
		}
		if limit < len(want) {
			if got != nil {
				t.Fatalf("limit %d: should use the full postings plan", limit)
			}
			continue
		}
		refs, err := index.ExpandPostings(got)
		if err != nil || !slices.Equal(refs, want) {
			t.Fatalf("limit %d: got %v, %v, want %v", limit, refs, err, want)
		}
	}
}
