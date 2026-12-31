package mimirblocks

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestMappedFileIndexMatchesPrometheusAcrossReopen(t *testing.T) {
	root := t.TempDir()
	path := s3TestBlock(t, root, "requests")
	values := mimirFixtureValues(1025, "host")
	values[len(values)-1] = strings.Repeat("ö", 1024)
	writeMimirFixtureIndex(t, path, values)
	ctx := t.Context()
	full, err := index.NewFileReader(path, index.DecodePostingsRaw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = full.Close() })

	name, value := index.AllPostingsKey()
	cases := []struct {
		name   string
		values []string
	}{
		{name, []string{value}},
		{"missing-name", []string{"host-0000"}},
		{"host", nil},
		{"host", []string{"0", "1", "zzzzzz", strings.Repeat("界", 1024)}},
		{"host", []string{"host-1023", "host-0031z", "host-0000", "host-0032", "host-0031", "host-0032", values[len(values)-1]}},
		{"host", values},
	}
	match := func(value string) bool { return strings.HasPrefix(value, "host-00") || strings.HasPrefix(value, "ö") }

	for run := 0; run < 2; run++ {
		blocks, err := OpenBlocks(ctx, root)
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if err := closeBlocks(blocks); err != nil {
					t.Error(err)
				}
			}()
			if len(blocks) != 1 {
				t.Fatalf("got %d blocks", len(blocks))
			}
			mapped, ok := blocks[0].index.(*mappedFileIndex)
			if !ok {
				t.Fatalf("mounted reader type is %T", blocks[0].index)
			}
			for _, tc := range cases {
				p, err := mapped.Postings(ctx, tc.name, slices.Clone(tc.values)...)
				if err != nil {
					t.Fatal(err)
				}
				want, err := full.Postings(ctx, tc.name, slices.Clone(tc.values)...)
				if err != nil {
					t.Fatal(err)
				}
				compareFilePostings(t, p, want, fmt.Sprintf("exact %s (%d values)", tc.name, len(tc.values)))
			}
			compareFilePostings(t, mapped.PostingsForLabelMatching(ctx, "host", match),
				full.PostingsForLabelMatching(ctx, "host", match), "predicate")
			p, err := mapped.Postings(ctx, name, value)
			if err != nil {
				t.Fatal(err)
			}
			gotBuilder, wantBuilder := labels.NewScratchBuilder(2), labels.NewScratchBuilder(2)
			var gotChunks, wantChunks []chunks.Meta
			var count int
			for p.Next() {
				ref := p.At()
				if err := mapped.Series(ctx, ref, &gotBuilder, &gotChunks); err != nil {
					t.Fatal(err)
				}
				if err := full.Series(ref, &wantBuilder, &wantChunks); err != nil {
					t.Fatal(err)
				}
				if !labels.Equal(gotBuilder.Labels(), wantBuilder.Labels()) || !slices.Equal(gotChunks, wantChunks) {
					t.Fatalf("series %d disagrees with Prometheus", ref)
				}
				count++
			}
			if err := p.Err(); err != nil || count != len(values) {
				t.Fatalf("walked %d series: %v", count, err)
			}
		}()
	}
}

func TestMappedFileIndexLabelValuesOutliveClose(t *testing.T) {
	root := t.TempDir()
	s3TestBlock(t, root, "requests")
	blocks, err := OpenBlocks(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := blocks[0].Labels(t.Context(), "__name__")
	if err := closeBlocks(blocks); err != nil {
		t.Fatal(err)
	}
	if readErr != nil || !slices.Equal(got, []string{"requests"}) {
		t.Fatalf("label values after close = %q, %v", got, readErr)
	}
}

func compareFilePostings(t *testing.T, got, want index.Postings, query string) {
	t.Helper()
	gotRefs, err := index.ExpandPostings(got)
	if err != nil {
		t.Fatal(err)
	}
	wantRefs, err := index.ExpandPostings(want)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotRefs, wantRefs) {
		t.Fatalf("%s: got %d references, want %d", query, len(gotRefs), len(wantRefs))
	}
}
