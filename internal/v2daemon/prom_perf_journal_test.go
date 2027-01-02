package v2daemon

import (
	"bytes"
	"net/http"
	"runtime"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func perfJournalStore(t *testing.T) (*journalObjectTestServer, *PrometheusStore) {
	t.Helper()
	objects, cfg := journalStoreTest(t, true)
	cfg.JournalS3.GroupWindow = 25 * time.Millisecond
	cfg.JournalS3.GroupPipeline = true
	return objects, openJournalTestStore(t, cfg)
}

// spec: A group prepares 1 immutable head while its journal write is blocked and publishes 0 heads before the receipt.
func TestPerfPrometheusJournalHeadOverlap(t *testing.T) {
	objects, store := perfJournalStore(t)
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	group := promJournalCommit{batches: make(map[string][]prom.WriteSeries)}
	for index := range 2 {
		series := prom.WriteSeries{Name: name, Data: []points.Point{{Timestamp: int64(index + 1), Value: float64(index + 1)}}}
		payload, err := store.encoder.encode(promRequest{tenant: "one", batch: []prom.WriteSeries{series}})
		require(t, err)
		group.batches["one"] = append(group.batches["one"], series)
		group.payloads = append(group.payloads, payload)
	}
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		objects.setPut(func(_ http.ResponseWriter, _ *http.Request, persist func()) {
			close(started)
			<-release
			persist()
		})
		defer objects.setPut(nil)
		finished := make(chan error, 1)
		go func() { finished <- store.finishPromJournal(&group, nil) }()
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Error("journal PUT did not block")
		}
		stack := make([]byte, 1<<20)
		stack = stack[:runtime.Stack(stack, true)]
		prepared := 0
		for _, goroutine := range bytes.Split(stack, []byte("\n\n")) {
			if bytes.Contains(goroutine, []byte("[chan send")) && bytes.Contains(goroutine, []byte("finishPromJournal.func1(")) {
				prepared++
			}
		}
		if prepared != 1 || store.pendingBlocks != 0 {
			t.Errorf("while PUT was blocked: %d prepared heads, %d published blocks", prepared, store.pendingBlocks)
		}
		close(release)
		require(t, <-finished)
		if store.pendingBlocks != 1 {
			t.Fatalf("published %d blocks after the receipt", store.pendingBlocks)
		}
	})
}

// spec: Overlapped journal compression recycles 2 raw buffers across admitted requests.
func TestPerfPrometheusJournalCompressionBuffers(t *testing.T) {
	zstd, err := newPromJournalZstd()
	require(t, err)
	t.Cleanup(func() { zstd.Close() })
	encoder := promJournalEncoder{zstd: zstd, raw: make([]byte, 0, 4096), spare: make([]byte, 0, 4096)}
	first, second := &encoder.raw[:cap(encoder.raw)][0], &encoder.spare[:cap(encoder.spare)][0]
	request := promRequest{tenant: "one", batch: []prom.WriteSeries{{Name: "one.metric", Data: []points.Point{{Timestamp: 1, Value: 2}}}}}
	var compression promJournalCompression
	var payloads [][]byte
	defer func() { compression.finish(payloads) }()
	for index := range 6 {
		request.arrival = int64(index)
		payloads, err = encoder.appendAdmitted(payloads, promWrite{}, request, &compression)
		require(t, err)
		if compression.pending != index+1 || payloads[index] != nil {
			t.Fatalf("request %d did not leave compression outstanding", index)
		}
		first, second = second, first
		if cap(encoder.raw) == 0 || cap(encoder.spare) == 0 || &encoder.raw[:cap(encoder.raw)][0] != first || &encoder.spare[:cap(encoder.spare)][0] != second {
			t.Fatalf("request %d did not rotate the two scratch buffers", index)
		}
	}
}

// spec: An unchanged wide scalar request reuses 1 speculative compressed payload during admission.
func TestPerfPrometheusSpeculativeJournalReuse(t *testing.T) {
	worker, err := newPromJournalZstd()
	require(t, err)
	t.Cleanup(func() { worker.Close() })
	encoder := promJournalEncoder{zstd: worker}
	request := promRequest{tenant: "one", batch: make([]prom.WriteSeries, 128)}
	for index := range request.batch {
		request.batch[index] = prom.WriteSeries{
			Name: "one.metric.id:" + strconv.Itoa(index), Data: []points.Point{{Timestamp: 1, Value: 2}},
		}
	}
	size := request.speculativeJournalSize()
	if size == 0 {
		t.Fatal("wide scalar requests no longer qualify for speculation")
	}
	speculation := encoder.speculate(request, size)
	if speculation == nil {
		t.Fatal("no speculative payload")
	}
	<-speculation.done
	payloads, err := encoder.appendAdmitted(nil, promWrite{promRequest: request, speculative: speculation}, request, nil)
	require(t, err)
	if len(payloads) != 1 || len(payloads[0]) == 0 || &payloads[0][0] != &speculation.payload[0] {
		t.Fatal("the admitted request did not reuse its existing compressed payload")
	}
}
