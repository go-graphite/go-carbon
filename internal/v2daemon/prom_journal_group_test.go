package v2daemon

import (
	"bytes"
	"errors"
	"math"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"google.golang.org/protobuf/encoding/protowire"
)

func testJournalCollector(t *testing.T, window time.Duration, budget int) *PrometheusStore {
	t.Helper()
	encoder, err := newPromJournalZstd()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { encoder.Close() })
	return &PrometheusStore{
		encoder: promJournalEncoder{zstd: encoder}, writes: make(chan promWrite, inputlog.MaxRequestGroup),
		stop: make(chan struct{}), journalGroupWindow: window, journalGroupBytes: budget,
	}
}

// spec: The journal collector batches a burst of 21 requests arriving 10 ms apart into one ordered commit group within half a second.
func TestPerfPrometheusJournalGroupWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window = 400 * time.Millisecond
		p := testJournalCollector(t, window, 32<<20)
		start := time.Now()
		go func() {
			for i := 1; i <= 20; i++ {
				time.Sleep(10 * time.Millisecond)
				p.writes <- promWrite{promRequest: promRequest{arrival: int64(i)}}
			}
		}()
		got, next := p.collectPromWrites([]promWrite{{}})
		if next != nil || len(got) != 21 || time.Since(start) > 500*time.Millisecond {
			t.Fatalf("group=%d queued=%v wait=%v", len(got), next != nil, time.Since(start))
		}
		for i, w := range got {
			if int64(i) != w.arrival {
				t.Fatalf("request %d arrived out of order: %d", i, w.arrival)
			}
		}
	})
}

func TestPrometheusJournalGroupBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testJournalCollector(t, time.Second, 32<<20)
		req := promRequest{tenant: "one"}
		first := promWrite{promRequest: req}
		p.journalGroupBytes = inputlog.RequestGroupHeaderBytes + int(2*p.journalGroupCharge(req, 32<<20)) - 1
		p.writes <- promWrite{promRequest: promRequest{tenant: "two"}}
		start := time.Now()
		group, next := p.collectPromWrites([]promWrite{first})
		if len(group) != 1 || next == nil || next.tenant != "two" || time.Since(start) != 0 {
			t.Fatalf("byte boundary: group=%d next=%v waited=%v", len(group), next, time.Since(start))
		}
		p.journalGroupBytes = 32 << 20
		for range inputlog.MaxRequestGroup {
			p.writes <- first
		}
		group, next = p.collectPromWrites([]promWrite{first})
		if len(group) != inputlog.MaxRequestGroup || next != nil || len(p.writes) != 1 || time.Since(start) != 0 {
			t.Fatalf("count boundary: group=%d next=%v queue=%d wait=%v", len(group), next, len(p.writes), time.Since(start))
		}
		<-p.writes
		go func() {
			time.Sleep(50 * time.Millisecond)
			close(p.stop)
		}()
		group, next = p.collectPromWrites([]promWrite{first})
		if len(group) != 1 || next != nil || time.Since(start) != 50*time.Millisecond {
			t.Fatalf("shutdown: group=%d next=%v wait=%v", len(group), next, time.Since(start))
		}
	})
}

func TestPrometheusJournalImmediateGroup(t *testing.T) {
	p := testJournalCollector(t, 0, 0)
	for range promImmediateGroupSize {
		p.writes <- promWrite{}
	}
	got, next := p.collectPromWrites([]promWrite{{}})
	if len(got) != promImmediateGroupSize || next != nil || len(p.writes) != 1 {
		t.Fatalf("group=%d queued=%v remaining=%d", len(got), next != nil, len(p.writes))
	}
}

func TestPrometheusJournalGroupChargeBoundsScalarFrame(t *testing.T) {
	p := testJournalCollector(t, time.Second, 32<<20)
	req := promRequest{tenant: "one", batch: []prom.WriteSeries{{
		Name: "one|metric", Data: make([]points.Point, 100),
	}}}
	charge := p.journalGroupCharge(req, int64(p.journalGroupBytes))
	for i := range req.batch[0].Data {
		ts := int64(i * (1 << 20))
		req.batch[0].Data[i] = points.Point{Timestamp: ts, Value: math.Float64frombits(uint64(i) * 0xa2e9b8373)}
		req.batch[0].Late.Append(ts)
	}
	req.head = bytes.Repeat([]byte{1}, len(req.batch[0].Name)+44)
	payload, err := p.encoder.encode(req)
	if err != nil || int64(protowire.SizeBytes(len(payload))) > charge {
		t.Fatalf("payload size=%d charge=%d err=%v", len(payload), charge, err)
	}
	if got := p.journalGroupCharge(req, 1024); got <= 1024 {
		t.Fatalf("precomputed auxiliary record should commit on its own: %d", got)
	}
}

func TestPrometheusJournalWindowRestoresWideGroup(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	cfg.JournalS3.GroupWindow = 400 * time.Millisecond
	owner := openJournalTestStore(t, cfg)
	const count = 20
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	writes := make([]promWrite, count)
	for i := range writes {
		writes[i] = promWrite{
			promRequest: promRequest{tenant: "one", arrival: int64(i), batch: []prom.WriteSeries{{
				Name: name, Data: []points.Point{{Timestamp: int64(i + 1), Value: float64(i)}},
			}}},
			result: make(chan promWriteResult, 1),
		}
	}
	// Drive the ordered commit directly while the owner idles, to hold the
	// conditional response without depending on wall-clock group formation.
	started, release := make(chan struct{}), make(chan struct{})
	objects.setPut(func(_ http.ResponseWriter, r *http.Request, persist func()) {
		persist()
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	commitDone := make(chan struct{})
	go func() {
		owner.commit(writes)
		close(commitDone)
	}()
	select {
	case <-started:
	case <-time.After(cfg.JournalS3.Timeout):
		t.Fatal("conditional PUT did not start")
	}
	select {
	case ack := <-writes[0].result:
		t.Errorf("ACK before receipt: %v", ack)
	default:
	}
	close(release)
	<-commitDone
	for i, w := range writes {
		select {
		case ack := <-w.result:
			if err := errors.Join(ack.rejected, ack.err); err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
		default:
			t.Fatalf("request %d did not finish", i)
		}
	}
	data := objects.snapshot()["prom-journal-v1/stream/"+promSequence("request", 1)].data
	records, err := inputlog.ParseRequestSegment(data, 1)
	if err != nil || len(records) != count {
		t.Fatalf("S3 group had %d records: %v", len(records), err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Path = t.TempDir()
	cfg.JournalS3.RequireExisting = true
	restored := openJournalTestStore(t, cfg)
	if restored.sequence != count {
		t.Fatalf("restored sequence=%d, want %d", restored.sequence, count)
	}
	rows, err := restored.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 1, End: count,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}})
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != count {
		t.Fatalf("restore returned %v: %v", rows, err)
	}
	for i, sample := range rows[0].Samples {
		if sample.Timestamp != int64(i+1) || sample.Value != float64(i) {
			t.Fatalf("incorrect restored sample %d: %+v", i, sample)
		}
	}
}
