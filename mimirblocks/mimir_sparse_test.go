package mimirblocks

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"google.golang.org/protobuf/encoding/protowire"
)

func mimirBytesField(dst []byte, n protowire.Number, data []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, n, protowire.BytesType), data)
}

func mimirVarintField(dst []byte, n protowire.Number, value int64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(dst, n, protowire.VarintType), uint64(value))
}

// Write the wire-format fixture from a TSDB index, including its final value
// even when that value falls between sampling intervals.
func mimirWireFixture(t *testing.T, o *remoteObject, sampling int) []byte {
	t.Helper()
	ctx := t.Context()
	toc, err := readIndexTOC(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	h, err := buildSparseHeader(ctx, o, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var offsets []byte
	for _, off := range h.SymbolOffsets {
		offsets = protowire.AppendVarint(offsets, uint64(off)-toc.Symbols)
	}
	sym := mimirBytesField(nil, 1, offsets)
	sym = mimirVarintField(sym, 2, int64(h.SymbolCount))
	c, count, err := indexSection(ctx, o, int64(toc.PostingsTable), o.size-indexTOCSize)
	if err != nil {
		t.Fatal(err)
	}
	type entry struct {
		value       string
		table, list int64
	}
	var names []string
	groups := map[string][]entry{}
	for range count {
		table := c.pos - int64(toc.PostingsTable)
		n, v, off, err := c.posting()
		if err != nil {
			t.Fatal(err)
		}
		name := string(n)
		if len(groups[name]) == 0 {
			names = append(names, name)
		}
		groups[name] = append(groups[name], entry{string(v), table, off})
	}
	var postings []byte
	// Protobuf map order is not index table order.
	for i := len(names) - 1; i >= 0; i-- {
		name := names[i]
		group := groups[name]
		var records []byte
		for j, a := range group {
			if j%sampling != 0 && j != len(group)-1 {
				continue
			}
			anchor := mimirVarintField(mimirBytesField(nil, 1, []byte(a.value)), 2, a.table)
			records = mimirBytesField(records, 1, anchor)
		}
		bound := int64(toc.PostingsTable) - 4
		if i+1 < len(names) {
			bound = groups[names[i+1]][0].list - 4
		}
		records = mimirVarintField(records, 2, bound)
		postings = mimirBytesField(postings, 1, mimirBytesField(mimirBytesField(nil, 1, []byte(name)), 2, records))
	}
	// The production wire puts the rate after the postings groups.
	postings = mimirVarintField(postings, 2, int64(sampling))
	return mimirBytesField(mimirBytesField(nil, 1, sym), 2, postings)
}

func gzipMimirFixture(t *testing.T, wire []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	if _, err := z.Write(wire); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes()
}

func mimirFixtureValues(n int, prefix string) []string {
	values := make([]string, n)
	for i := range values {
		values[i] = fmt.Sprintf("%s-%04d", prefix, i)
	}
	return values
}

func writeMimirFixtureIndex(t *testing.T, path string, values []string) {
	t.Helper()
	w, err := index.NewWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	names := append([]string{"__name__", "host", "requests"}, values...)
	sort.Strings(names)
	for _, name := range names {
		if err := w.AddSymbol(name); err != nil {
			t.Fatal(err)
		}
	}
	for i, value := range values {
		if err := w.AddSeries(storage.SeriesRef(i), labels.FromStrings("__name__", "requests", "host", value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestMimirSparseHeaderAnchors(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		rate int
	}{
		{name: "aligned terminal", n: postingStride + 1, rate: mimirDefaultSampling},
		{name: "early terminal", n: postingStride - 6, rate: mimirDefaultSampling},
		{name: "nondefault sampling", n: 2*postingStride - 6, rate: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := mimirFixtureValues(tc.n, "node")
			values[len(values)-1] = strings.Repeat("z", 96<<10)
			o := openMimirFixtureIndex(t, values)
			wire := mimirWireFixture(t, o, tc.rate)
			if len(wire) <= 64<<10 {
				t.Fatal("fixture must span more than one decoder buffer")
			}
			got, err := convertMimirSparseHeader(t.Context(), o, gzipMimirFixture(t, wire), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			want, err := buildSparseHeader(t.Context(), o, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("converted %d host anchors, scan built %d", len(got.Postings["host"]), len(want.Postings["host"]))
			}
		})
	}
}

func openMimirFixtureIndex(t *testing.T, values []string) *remoteObject {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "examples", "archive", "block")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeMimirFixtureIndex(t, filepath.Join(dir, "index"), values)
	endpoint := s3fixture.Open(t, root)
	b, err := NewS3Bucket(t.Context(), endpoint.Client, "examples", "archive")
	if err != nil {
		t.Fatal(err)
	}
	o, err := openRemoteObject(t.Context(), b, "block/index", newPageCache(8*pageBytes))
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestMimirSparseHeaderRejectionReason(t *testing.T) {
	o := openMimirFixtureIndex(t, mimirFixtureValues(postingStride+1, "node"))
	wire := mimirWireFixture(t, o, mimirDefaultSampling)
	valid := gzipMimirFixture(t, wire)
	invalidLength := protowire.AppendTag(nil, 1, protowire.BytesType)
	invalidLength = protowire.AppendVarint(invalidLength, 1<<30)
	wrongType := protowire.AppendTag(nil, 2, protowire.Fixed32Type)
	for _, tc := range []struct {
		name   string
		data   []byte
		budget int64
		kind   error
		reason string
	}{
		{"unknown field", gzipMimirFixture(t, mimirVarintField(slices.Clone(wire), 7, 42)), 1 << 20, errMimirSparse, "header field 7 (wire type 0)"},
		{"unsupported wire type", gzipMimirFixture(t, wrongType), 1 << 20, errMimirSparse, "field 2 has wire type 5"},
		{"oversized field", gzipMimirFixture(t, invalidLength), 1 << 20, errMimirSparse, "length 1073741824 exceeds remaining"},
		{"duplicate member", slices.Concat(valid, valid), 1 << 20, errMimirSparse, "trailing compressed bytes"},
		{"truncated member", valid[:len(valid)-1], 1 << 20, errMimirSparse, "gzip payload"},
		{"symbol budget", valid, 256, errSparseHeaderMemoryBudget, "symbols need"},
		{"postings budget", valid, 400, errSparseHeaderMemoryBudget, "label"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := convertMimirSparseHeader(t.Context(), o, tc.data, tc.budget)
			if got != nil || !errors.Is(err, tc.kind) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got header=%t, error=%v, want %v with %q", got != nil, err, tc.kind, tc.reason)
			}
		})
	}
}

func TestMimirSparseHeaderFallbackAndLookup(t *testing.T) {
	root := t.TempDir()
	path := s3TestBlock(t, filepath.Join(root, "examples", "archive"), "requests")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeMimirFixtureIndex(t, path, mimirFixtureValues(2*postingStride-20, "node"))
	dir := filepath.Dir(path)
	foreign := filepath.Join(dir, "foreign-index")
	writeMimirFixtureIndex(t, foreign, mimirFixtureValues(2*postingStride-20, "peer"))
	id := filepath.Base(dir)
	endpoint := s3fixture.Open(t, root)
	ctx := t.Context()
	cfg := S3Config{Client: endpoint.Client, Bucket: "examples", Prefix: "archive", HeaderCacheBytes: 1 << 20, PageCacheBytes: 4 * pageBytes}

	bucket, err := NewS3Bucket(ctx, cfg.Client, cfg.Bucket, cfg.Prefix)
	if err != nil {
		t.Fatal(err)
	}
	fixture := func(name string) []byte {
		t.Helper()
		object, err := openRemoteObject(ctx, bucket, id+"/"+name, newPageCache(cfg.PageCacheBytes))
		if err != nil {
			t.Fatal(err)
		}
		return gzipMimirFixture(t, mimirWireFixture(t, object, mimirDefaultSampling))
	}
	valid, wrong := fixture("index"), fixture("foreign-index")
	corrupt := slices.Clone(valid)
	corrupt[len(corrupt)-8] ^= 1

	answer := func(ctx context.Context, b *Block) [][]string {
		t.Helper()
		var result [][]string
		for _, name := range []string{"__name__", "host", "absent"} {
			values, err := b.Labels(ctx, name)
			if err != nil {
				t.Fatal(err)
			}
			result = append(result, values)
		}
		for _, matcher := range []*labels.Matcher{
			labels.MustNewMatcher(labels.MatchEqual, "host", "node-0269"),
			labels.MustNewMatcher(labels.MatchRegexp, "host", "node-02.*"),
			labels.MustNewMatcher(labels.MatchNotEqual, "host", "node-0256"),
			labels.MustNewMatcher(labels.MatchEqual, "host", "peer-0269"),
		} {
			var series []string
			if err := b.Visit(ctx, []*labels.Matcher{matcher}, false, func(l labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
				series = append(series, l.String())
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			result = append(result, series)
		}
		return result
	}
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("live=%t", live), func(t *testing.T) {
			if live {
				d := fmt.Sprintf(`{"version":1,"updated_at":%d,"blocks":[{"block_id":%q,"min_time":0,"max_time":10,"segments_num":0}]}`, time.Now().Unix(), id)
				var compressed bytes.Buffer
				gz := gzip.NewWriter(&compressed)
				if _, err := gz.Write([]byte(d)); err != nil {
					t.Fatal(err)
				}
				if err := gz.Close(); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "..", "bucket-index.json.gz"), compressed.Bytes(), 0600); err != nil {
					t.Fatal(err)
				}
			}
			var want [][]string
			for _, tc := range []struct {
				name           string
				data           []byte
				disable, dense bool
				hit, fallback  uint64
			}{
				{name: "disabled", data: valid, disable: true},
				{name: "dense", data: valid, dense: true, hit: 1},
				{name: "valid", data: valid, hit: 1},
				{name: "truncated", data: valid[:len(valid)-1], fallback: 1},
				{name: "corrupt", data: corrupt, fallback: 1},
				{name: "foreign", data: wrong, fallback: 1},
				{name: "missing", fallback: 1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					sidecar := filepath.Join(dir, mimirSparseName)
					if tc.data == nil {
						if err := os.Remove(sidecar); err != nil {
							t.Fatal(err)
						}
					} else if err := os.WriteFile(sidecar, tc.data, 0600); err != nil {
						t.Fatal(err)
					}
					size := len(tc.data)
					if tc.data == nil {
						size = len(valid)
					}
					meta := map[string]any{"ulid": id, "version": 1, "minTime": 0, "maxTime": 10, "thanos": map[string]any{
						"files": []map[string]any{{"rel_path": mimirSparseName, "size_bytes": size}},
					}}
					raw, err := json.Marshal(meta)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(dir, "meta.json"), raw, 0600); err != nil {
						t.Fatal(err)
					}
					cfg := cfg
					cfg.CacheDir = t.TempDir()
					cfg.DisableMimirSparseHeader = tc.disable
					if tc.dense {
						cfg.IndexSectionsCacheBytes = 1 << 20
					}
					var blocks []*Block
					var hits, fallbacks uint64
					if live {
						s, err := OpenBlockSource(ctx, "", &cfg, SyncConfig{SyncInterval: time.Hour}, nil, 0)
						if err != nil {
							t.Fatal(err)
						}
						t.Cleanup(func() { _ = s.Close() })
						snap, err := s.Sync(ctx, nil, time.Now())
						if err != nil {
							t.Fatal(err)
						}
						blocks = snap.Blocks
						if before := s.DiscoveryCounts(); before.MimirSparseHits != 0 || before.MimirSparseFallbacks != 0 {
							t.Fatalf("sync opened a sparse header: %+v", before)
						}
						if len(blocks) == 1 {
							if err := blocks[0].WithOpen(ctx, func(*Block) error { return nil }); err != nil {
								t.Fatal(err)
							}
						}
						counts := s.DiscoveryCounts()
						hits, fallbacks = counts.MimirSparseHits, counts.MimirSparseFallbacks
					} else {
						b, err := NewS3Bucket(ctx, cfg.Client, cfg.Bucket, cfg.Prefix)
						if err != nil {
							t.Fatal(err)
						}
						files, err := inventory(ctx, b)
						if err != nil {
							t.Fatal(err)
						}
						blocks, err = openS3Files(ctx, b, cfg, files, nil, nil, nil)
						if err != nil {
							t.Fatal(err)
						}
						hits, fallbacks = b.mimirSparseHits.Load(), b.mimirSparseFallbacks.Load()
					}
					t.Cleanup(func() {
						if err := closeBlocks(blocks); err != nil {
							t.Error(err)
						}
					})
					if len(blocks) != 1 || hits != tc.hit || fallbacks != tc.fallback {
						t.Fatalf("blocks=%d hits=%d fallbacks=%d, want 1/%d/%d", len(blocks), hits, fallbacks, tc.hit, tc.fallback)
					}
					got := answer(ctx, blocks[0])
					if tc.disable {
						want = got
						if !slices.Equal(got[3], []string{`{__name__="requests", host="node-0269"}`}) {
							t.Fatalf("unexpected scanner answer: %v", got[3])
						}
					} else if !reflect.DeepEqual(got, want) {
						t.Fatal("lookups differ from index scan")
					}
				})
			}
		})
	}
}
