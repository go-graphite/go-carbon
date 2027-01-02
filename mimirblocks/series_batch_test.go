package mimirblocks

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/index"
)

func seriesBatchFixture(t *testing.T, corrupt bool) (*sparseIndex, []storage.SeriesRef, *s3fixture.Endpoint) {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "examples", "history")
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 16)
	refs := make([]storage.SeriesRef, 0, 2*minSeriesBatch)
	for i := range cap(refs) {
		if i > 0 && i%2 == 0 {
			data = append(data, make([]byte, int(2*pageBytes)+512+16)...)
		}
		padding := -len(data) & 15
		data = append(data, make([]byte, padding)...)
		refs = append(refs, storage.SeriesRef(len(data)/16))
		var payload encoding.Encbuf
		payload.PutUvarint(0) // labels
		n := 1
		if i == 1 || i == cap(refs)-1 {
			n = 512 // longer than a usual series record
		}
		payload.PutUvarint(n)
		payload.PutVarint64(int64(i))
		payload.PutUvarint64(1)
		payload.PutUvarint64(uint64(i))
		for range n - 1 {
			payload.PutUvarint64(1)
			payload.PutUvarint64(1)
			payload.PutVarint64(1)
		}
		data = binary.AppendUvarint(data, uint64(payload.Len()))
		data = append(data, payload.Get()...)
		data = binary.BigEndian.AppendUint32(data, crc32.Checksum(payload.Get(), crcTable))
		if corrupt && i == cap(refs)-3 {
			data[len(data)-1] ^= 1
		}
	}
	if err := os.WriteFile(filepath.Join(path, "index"), data, 0600); err != nil {
		t.Fatal(err)
	}
	endpoint := s3fixture.Open(t, root)
	bucket, err := NewS3Bucket(t.Context(), endpoint.Client, "examples", "history")
	if err != nil {
		t.Fatal(err)
	}
	obj, err := openRemoteObject(t.Context(), bucket, "index", newPageCache(4*pageBytes))
	if err != nil {
		t.Fatal(err)
	}
	header := &mappedHeader{sparseHeader: sparseHeader{SeriesStart: 16, SeriesEnd: int64(len(data))}}
	return &sparseIndex{object: obj, mappedHeader: header}, refs, endpoint
}

func TestSparseSeriesBatchRecords(t *testing.T) {
	for _, name := range []string{"valid", "corrupt"} {
		t.Run(name, func(t *testing.T) {
			idx, refs, endpoint := seriesBatchFixture(t, name == "corrupt")
			ctx := t.Context()
			block := &Block{index: idx}
			batch := sparseSeriesBatch{ctx: ctx, block: block, index: idx, postings: index.NewListPostings(refs)}
			builder := labels.NewScratchBuilder(0)
			var got, want []chunks.Meta
			var mismatches int
			for i := 0; batch.Next(); i++ {
				if batch.At() != refs[i] {
					t.Fatalf("ref %d: got %d, want %d", i, batch.At(), refs[i])
				}
				if i == 0 && len(batch.pages) != len(refs)/2 {
					t.Fatalf("got %d pages for %d series in pairs", len(batch.pages), len(refs))
				}
				actual := idx.series(ctx, refs[i], &builder, &got, &batch)
				expected := idx.Series(ctx, refs[i], &builder, &want)
				if actual != nil || expected != nil {
					if actual == nil || expected == nil || actual.Error() != expected.Error() ||
						!strings.Contains(actual.Error(), "checksum mismatch") {
						t.Fatalf("ref %d: batch error %v, single error %v", i, actual, expected)
					}
					mismatches++
				} else if !slices.Equal(got, want) {
					t.Fatalf("ref %d: batch returned %d chunks, single returned %d", i, len(got), len(want))
				}
			}
			if (name == "valid" && mismatches != 0) || (name == "corrupt" && mismatches != 1) {
				t.Fatalf("saw %d checksum failures", mismatches)
			}
			if max := endpoint.MaxRange.Load(); max == 0 || max > scanBytes {
				t.Fatalf("invalid range maximum %d", max)
			}
		})
	}
}

type seriesBatchHTTPClient func(*http.Request) (*http.Response, error)

func (f seriesBatchHTTPClient) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestSparseSeriesBatchSharedLimitAndCancellation(t *testing.T) {
	idx, refs, endpoint := seriesBatchFixture(t, false)
	started := make(chan struct{}, len(refs)*2)
	cfg := endpoint.Client
	cfg.HTTPClient = seriesBatchHTTPClient(func(req *http.Request) (*http.Response, error) {
		started <- struct{}{}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	bucket, err := NewS3Bucket(ctx, cfg, "examples", "history")
	if err != nil {
		t.Fatal(err)
	}
	idx.object.bucket = bucket
	done := make(chan error, 2)
	for range cap(done) {
		go func() {
			block := &Block{index: idx}
			batch := sparseSeriesBatch{ctx: ctx, block: block, index: idx, postings: index.NewListPostings(refs)}
			batch.Next()
			off, err := idx.seriesOffset(batch.At())
			if err == nil {
				_, err = batch.record(off)
			}
			if err == nil {
				err = ctx.Err()
			}
			done <- err
		}()
	}
	for range concurrentGets {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("parallel requests did not fill the shared GET limit")
		}
	}
	select {
	case <-started:
		t.Fatal("parallel requests exceeded the shared GET limit")
	default:
	}
	if got := len(idx.object.pages.gets); got != concurrentGets {
		t.Fatalf("%d active range reads, want %d", got, concurrentGets)
	}
	cancel()
	for range cap(done) {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("read returned %v after cancellation", err)
			}
		case <-time.After(time.Second):
			t.Fatal("canceled range requests did not finish")
		}
	}
}

// spec: A repeated Mimir series batch served by retained disk pages makes 0 additional index GETs.
func TestPerfSparseSeriesBatchSharesDiskPages(t *testing.T) {
	idx, refs, endpoint := seriesBatchFixture(t, false)
	cache := idx.object.pages
	disk, err := openDiskPages(t.TempDir(), int64(len(refs))*2*pageBytes, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disk.release(); err != nil {
			t.Error(err)
		}
	})
	cache.disk = disk

	read := func(prefetch bool) {
		t.Helper()
		var rows seriesRefs = index.NewListPostings(refs)
		var batch *sparseSeriesBatch
		if prefetch {
			batch = &sparseSeriesBatch{ctx: t.Context(), block: &Block{index: idx}, index: idx, postings: rows}
			rows = batch
		}
		builder := labels.NewScratchBuilder(0)
		var metas []chunks.Meta
		for i := 0; rows.Next(); i++ {
			metas = metas[:0]
			if err := idx.series(t.Context(), rows.At(), &builder, &metas, batch); err != nil {
				t.Fatal(err)
			}
			if len(metas) == 0 || metas[0].MinTime != int64(i) {
				t.Fatalf("ref %d: unexpected chunk metadata %v", i, metas)
			}
		}
	}

	// Warm the object with the ordinary reader, leaving most pages only
	// on disk. A batch with no decoded entries must reuse those pages.
	read(false)
	if gets := endpoint.IndexGets.Load(); gets != int64(len(refs)/2) {
		t.Fatalf("cold serial reader made %d GETs, want %d", gets, len(refs)/2)
	}
	before := endpoint.IndexGets.Load()
	read(true)
	if got := endpoint.IndexGets.Load() - before; got != 0 {
		t.Fatalf("warm batch made %d GETs, want zero", got)
	}
}
