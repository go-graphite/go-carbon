package v2daemon

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const journalPerfEndpoint = "http://s3.example"

type journalPerfTransport struct {
	http.Handler
	mu    sync.Mutex
	calls []string
}

func (f *journalPerfTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	f.mu.Lock()
	f.calls = append(f.calls, req.Method+" "+req.URL.Path)
	f.mu.Unlock()
	out := httptest.NewRecorder()
	f.ServeHTTP(out, req)
	return out.Result(), nil
}

func (f *journalPerfTransport) takeCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

// spec: S3 intake writes 1 journal object per acknowledgment and updates the owner only on the first of 2 acknowledgments.
func TestPerfJournalAckRequests(t *testing.T) {
	objects := &journalObjectTestServer{objects: make(map[string]journalObject), serverTime: time.Now()}
	transport := &journalPerfTransport{Handler: objects}
	config := checkpointStoreTestConfig(journalStoreTestConfig(t, journalPerfEndpoint, &http.Client{Transport: transport}))
	owner := openJournalTestStore(t, config)
	transport.takeCalls()
	for seq := uint64(1); seq <= 2; seq++ {
		require(t, appendJournalTestPoint(t, owner, int64(seq), 0))
		want := []string{"PUT /archive/prom-journal-v1/stream/" + promSequence("request", seq)}
		if seq == 1 {
			want = append(want, "PUT /archive/prom-journal-v1/stream/owner")
		}
		if got := transport.takeCalls(); !slices.Equal(got, want) {
			t.Fatalf("ACK %d requests = %q, want %q", seq, got, want)
		}
	}
}

// spec: A 1 MiB checkpoint image uses at most 128 KiB of heap allocation while encoding its already-owned payload.
func TestPerfFullCheckpointImageHeap(t *testing.T) {
	store := checkpointBlockStore(t.TempDir())
	text := strings.Repeat("x", 1020)
	for row := range 1024 {
		store.latest.names = append(store.latest.names, fmt.Sprintf("%04d%s", row, text))
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	image, err := store.encodeFullCheckpoint(t.Context(), v2part.Digest{1}, 1, v2part.Digest{2}, prompart.IntakeCatalogAnchor{})
	runtime.ReadMemStats(&after)
	require(t, err)
	defer image.close()
	if image.Size() <= 1<<20 || after.TotalAlloc-before.TotalAlloc > 128<<10 {
		t.Fatalf("checkpoint size = %d, heap allocation = %d", image.Size(), after.TotalAlloc-before.TotalAlloc)
	}
}

// spec: A retired local owner checkpoint stores a 64 KiB repetitive link in at most 1 KiB.
func TestPerfRetiredCheckpointBytes(t *testing.T) {
	dir := t.TempDir()
	store := &PrometheusStore{checkpoints: dir, retireJournal: true}
	payload := bytes.Repeat([]byte{1, 2, 3, 4}, 16<<10)
	require(t, store.publishCheckpoint(dir, store.compactLocalCheckpoints(), payload))
	info, err := os.Stat(filepath.Join(dir, promCheckpointName))
	require(t, err)
	if info.Size() > 1<<10 {
		t.Fatalf("checkpoint has %d bytes, want at most 1024", info.Size())
	}
	got, packed, err := readPromCheckpoint(filepath.Join(dir, promCheckpointName))
	require(t, err)
	if !packed || !bytes.Equal(got, payload) {
		t.Fatal("compaction did not preserve the exact link bytes")
	}
}
