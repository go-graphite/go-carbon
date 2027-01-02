package mimirblocks

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"google.golang.org/protobuf/encoding/protowire"
)

type sparsePerfFixture struct {
	object *remoteObject
	raw    []byte
	header []byte
	gets   atomic.Int64
	scans  atomic.Int64
	before func(*http.Request)
}

// spec: Restoring 8,192 retained Mimir disk pages starts 2 metadata workers when 2 logical processors are available.
func TestPerfDiskPageRestoreWorkers(t *testing.T) {
	const pages = 8192
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed")
	if err := os.WriteFile(seed, make([]byte, diskPageChecksum+1), 0600); err != nil {
		t.Fatal(err)
	}
	for page := range pages {
		if err := os.Link(seed, filepath.Join(dir, fmt.Sprintf("%064x", page))); err != nil {
			t.Fatal(err)
		}
	}
	previous := runtime.GOMAXPROCS(2)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	runtime.GC()
	samples := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	cache := &diskPages{dir: dir, limit: pages * diskPageCost(diskPageChecksum+1)}
	metrics.Read(samples)
	before := samples[0].Value.Uint64()
	err := cache.restore()
	metrics.Read(samples)
	if got := samples[0].Value.Uint64() - before; err != nil || got != 2 || len(cache.entries) != pages {
		t.Fatalf("metadata workers = %d, restored pages = %d, error = %v", got, len(cache.entries), err)
	}
}

func makeSparsePerfFixture(t *testing.T, count int) *sparsePerfFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index")
	writeMimirFixtureIndex(t, path, mimirFixtureValues(count, "node"))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &sparsePerfFixture{raw: raw}
	client := s3store.Config{Region: "us-east-1", Endpoint: "http://s3.example", PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		HTTPClient: pageHTTPClient(func(req *http.Request) (*http.Response, error) {
			if fixture.before != nil {
				fixture.before(req)
			}
			out := httptest.NewRecorder()
			out.Header().Set("ETag", `"fixed"`)
			data := fixture.raw
			if strings.HasSuffix(req.URL.Path, "/"+mimirSparseName) {
				data = fixture.header
			} else if req.Method == http.MethodGet {
				fixture.gets.Add(1)
				if req.Header.Get("Range") == "" || isSectionChecksum(req.Header.Get("Range")) {
					fixture.scans.Add(1)
				}
			}
			http.ServeContent(out, req, "index", time.Time{}, bytes.NewReader(data))
			return out.Result(), nil
		}),
	}
	bucket, err := NewS3Bucket(t.Context(), client, "archive", "history")
	if err != nil {
		t.Fatal(err)
	}
	fixture.object, err = openRemoteObject(t.Context(), bucket, "block/index", newPageCache(8*pageBytes))
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (fixture *sparsePerfFixture) sparseIndex(t *testing.T) *sparseIndex {
	t.Helper()
	cache := headerCache{dir: t.TempDir(), remaining: 1 << 20}
	header, err := cache.build(t.Context(), fixture.object, fixture.object.id, 0)
	if err != nil {
		t.Fatal(err)
	}
	sparse := &sparseIndex{object: fixture.object, mappedHeader: header}
	t.Cleanup(func() {
		if err := sparse.Close(); err != nil {
			t.Error(err)
		}
	})
	return sparse
}

// spec: A mounted index with 65 values retains 3 four-byte posting anchor offsets for the label and no copied anchor values.
func TestPerfMappedPostingAnchorOffsets(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 65)
	reader, err := newFileBlockIndex(mappedBytes(fixture.raw))
	if err != nil {
		t.Fatal(err)
	}
	mapped, ok := reader.(*mappedFileIndex)
	if !ok {
		t.Fatalf("mounted index type = %T", reader)
	}
	toc, err := index.NewTOCFromByteSlice(mappedBytes(fixture.raw))
	if err != nil {
		t.Fatal(err)
	}
	var compact []uint32 = mapped.postings["host"].anchors
	if len(compact) != 3 || &mapped.table[0] != &fixture.raw[toc.PostingsTable+4] {
		t.Fatalf("mapped index retains %d anchor offsets or copied the postings table", len(compact))
	}
}

// spec: Cold mount with 1 advertised native Mimir sparse header makes 0 raw index scan requests.
func TestPerfMimirSparseHeaderAvoidsScan(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 270)
	fixture.header = gzipMimirFixture(t, mimirWireFixture(t, fixture.object, 32))
	fixture.scans.Store(0)
	fixture.object.pages = newPageCache(8 * pageBytes)
	_, err := buildRemoteHeader(t.Context(), fixture.object, int64(len(fixture.header)), 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	if hits, scans := fixture.object.bucket.mimirSparseHits.Load(), fixture.scans.Load(); hits != 1 || scans != 0 {
		t.Fatalf("native sparse header hits = %d, raw scans = %d", hits, scans)
	}
}

// Each gzip header read, including Reset, allocates the optional Extra field anew.
// spec: A Mimir sparse header using the upstream default sampling rate is decoded in one gzip pass.
func TestPerfMimirDefaultSamplingOnePass(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 270)
	const upstreamDefaultSampling = 32
	wire := mimirWireFixture(t, fixture.object, upstreamDefaultSampling)
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	zip.Header.Extra = []byte("allocation marker")
	if _, err := zip.Write(wire); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	convert := func(raw []byte) {
		if _, err := convertMimirSparseHeader(t.Context(), fixture.object, raw, 1<<20); err != nil {
			t.Fatal(err)
		}
	}
	if raceDetector {
		convert(compressed.Bytes())
		return
	}
	unmarked := gzipMimirFixture(t, wire)
	plain := testing.AllocsPerRun(15, func() { convert(unmarked) })
	marked := testing.AllocsPerRun(15, func() { convert(compressed.Bytes()) })
	if marked-plain != 1 {
		t.Fatalf("gzip header reads = %.0f (%.0f marked minus %.0f unmarked allocations), want 1", marked-plain, marked, plain)
	}
}

// spec: Mimir streams a sparse header field larger than 64 MiB when it fits the index-derived bound.
func TestPerfMimirHeaderStreamsPastOldCap(t *testing.T) {
	const size = 65 << 20
	var compressed bytes.Buffer
	zip, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	if err != nil {
		t.Fatal(err)
	}
	prefix := protowire.AppendTag(nil, 1, protowire.BytesType)
	prefix = protowire.AppendVarint(prefix, size)
	zeros := make([]byte, 64<<10)
	write := func(raw []byte) {
		t.Helper()
		if _, err := zip.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	write(prefix)
	for range size / len(zeros) {
		write(zeros)
	}
	write(mimirBytesField(nil, 2, nil))
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	source := bytes.NewReader(compressed.Bytes())
	stream, err := gzip.NewReader(source)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var fields int
	err = mimirHeaderFields(source, stream, bufio.NewReaderSize(stream, 64<<10), size+64, func(field mimirField) error {
		fields++
		return field.data.skip()
	})
	if err != nil || fields != 2 {
		t.Fatalf("streamed %d fields: %v", fields, err)
	}
}

// spec: A finite same-label intersection of 3 values with 2 exclusions opens only 1 candidate postings list.
func TestPerfSparseFiniteSameLabelReads(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 16)
	sparse := fixture.sparseIndex(t)
	fixture.object.pages = newPageCache(0)
	fixture.gets.Store(0)
	postings, err := sparse.candidatePostings(t.Context(), []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchRegexp, "host", "node-0001|node-0002|node-0003"),
		labels.MustNewMatcher(labels.MatchNotRegexp, "host", "node-0001|node-0003"),
	})
	if err != nil || postings == nil {
		t.Fatalf("candidate lookup: %v, %v", postings, err)
	}
	refs, err := index.ExpandPostings(postings)
	if err != nil || len(refs) != 1 || fixture.gets.Load() != 4 {
		t.Fatalf("candidate refs = %v, requests = %d, err = %v; want 1 ref and 4 range reads", refs, fixture.gets.Load(), err)
	}
}

// spec: A sparse regex postings scan stops at 4 MiB of measured postings instead of opening the remaining lists.
func TestPerfSparseRegexPostingBudget(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 4)
	header, err := buildSparseHeader(t.Context(), fixture.object, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	const padding = 4 << 20
	tableStart := header.PostingsEnd + 8
	fixture.raw = bytes.Join([][]byte{fixture.raw[:tableStart], make([]byte, padding), fixture.raw[tableStart:]}, nil)
	fixture.object.size += padding
	fixture.object.pages = newPageCache(0)
	header.PostingsEnd += padding
	header.TableEnd += padding
	for _, anchors := range header.Postings {
		for anchor := range anchors {
			anchors[anchor].Table += padding
		}
	}
	mapped, err := decodeMappedHeader(header.encode(), fixture.object.size)
	if err != nil {
		t.Fatal(err)
	}
	sparse := &sparseIndex{object: fixture.object, mappedHeader: mapped}
	const length = 3<<20 + 4
	var offsets []int64
	if err := sparse.walkPostings(t.Context(), "host", "node-", false, func(_ string, offset int64) error {
		offsets = append(offsets, offset)
		return nil
	}); err != nil || len(offsets) != 4 {
		t.Fatalf("fixture offsets = %v: %v", offsets, err)
	}
	for _, offset := range offsets {
		binary.BigEndian.PutUint32(fixture.raw[offset:], length)
		binary.BigEndian.PutUint32(fixture.raw[offset+4:], (length-4)/4)
	}
	fixture.gets.Store(0)
	matcher := labels.MustNewMatcher(labels.MatchRegexp, "host", "node-00[0-9]+")
	_, err = sparse.measurePostings(t.Context(), matcher, nil, matcher.Prefix())
	if !errors.Is(err, errPostingBudget) || fixture.gets.Load() != 3 {
		t.Fatalf("requests = %d, error = %v; want table and 2 length reads before cutoff", fixture.gets.Load(), err)
	}
}

// spec: An interrupted sparse history lookup caches 0 candidate postings, and a complete lookup retains only its 1 verified reference.
func TestPerfSparseCacheVerifiedRefs(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 16)
	block := &Block{index: fixture.sparseIndex(t), stones: tombstones.NewMemTombstones()}
	CacheIndexLookups([]*Block{block}, 1<<20)
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "requests"),
		labels.MustNewMatcher(labels.MatchRegexp, "host", ".*0002")}
	stop := errors.New("visitor stopped")
	err := block.Visit(t.Context(), matchers, false, func(labels.Labels, []chunks.Meta, tombstones.Intervals) error { return stop })
	if !errors.Is(err, stop) || len(block.lookups.postings.entries) != 0 {
		t.Fatalf("interrupted visit cached %d entries: %v", len(block.lookups.postings.entries), err)
	}
	err = block.Visit(t.Context(), matchers, false, func(labels.Labels, []chunks.Meta, tombstones.Intervals) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	postings, check, pending, err := block.visitPostings(t.Context(), matchers)
	if err != nil || check || pending.block != nil {
		t.Fatalf("verified cache was not used: recheck=%t err=%v", check, err)
	}
	refs, err := index.ExpandPostings(postings)
	if err != nil || len(refs) != 1 {
		t.Fatalf("cached refs = %v, err = %v", refs, err)
	}
}

// spec: A repeated Mimir sparse symbol lookup takes 0 heap allocations after the first decode.
func TestPerfSparseSymbolDecodeCache(t *testing.T) {
	fixture := makeSparsePerfFixture(t, 16)
	sparse := fixture.sparseIndex(t)
	fixture.object.pages.symbols = newSymbolCache(64 << 10)
	ctx := t.Context()
	if got := testing.AllocsPerRun(20, func() {
		word, err := sparse.symbol(ctx, 1)
		if err != nil || word != "host" {
			t.Fatalf("symbol = %q, err = %v", word, err)
		}
	}); got != 0 {
		t.Fatalf("warm symbol allocs = %g, want 0", got)
	}
}

// spec: Mimir starts 1 background index-sections materialization without waiting for its first checksum read.
func TestPerfIndexSectionsStartAsync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := makeSparsePerfFixture(t, 16)
		cache, err := openSectionsCache(t.TempDir(), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := cache.release(); err != nil {
				t.Error(err)
			}
		})
		sparse := fixture.sparseIndex(t)
		entered, release, mounted := make(chan struct{}), make(chan struct{}), make(chan struct{})
		fixture.before = func(req *http.Request) {
			if isSectionChecksum(req.Header.Get("Range")) {
				select {
				case <-entered:
				default:
					close(entered)
				}
				<-release
			}
		}
		go func() {
			sparse.startSections(cache, time.Second)
			close(mounted)
		}()
		synctest.Wait()
		select {
		case <-entered:
		default:
			t.Error("materialization did not start")
		}
		select {
		case <-mounted:
		default:
			t.Error("starting materialization waited for the blocked read")
		}
		close(release)
		<-mounted
		if sparse.sectionsDone != nil {
			<-sparse.sectionsDone
		}
	})
}
