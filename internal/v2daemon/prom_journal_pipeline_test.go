package v2daemon

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

// spec: The journal collector buffers a second group of 2 requests while the first group is held by the consumer.
func TestPerfPrometheusJournalPipelineBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window = 100 * time.Millisecond
		p := testJournalCollector(t, window, 32<<20)
		p.writes = make(chan promWrite)
		groups := make(chan []promWrite)
		go p.collectPromWriteGroups(groups)
		p.writes <- promWrite{}
		first := <-groups
		if len(first) != 1 {
			t.Errorf("first group has %d requests", len(first))
		}
		p.writes <- promWrite{}
		p.writes <- promWrite{}
		time.Sleep(window)
		synctest.Wait()
		select {
		case p.writes <- promWrite{}:
			t.Error("collected a third group while the second was waiting for handoff")
		default:
		}
		close(p.stop)
		if second := <-groups; len(second) != 2 {
			t.Errorf("second group has %d requests", len(second))
		}
		if _, ok := <-groups; ok {
			t.Fatal("collector left a group after shutdown")
		}
	})
}

// spec: With an S3 journal PUT stalled, the owner collects 2 requests for the next group before acknowledging the first.
func TestPerfJournalPipelineCollectsDuringPut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		objects := &journalObjectTestServer{objects: make(map[string]journalObject), serverTime: time.Now()}
		client := compactReclaimHTTPClient(objects)
		cfg := checkpointStoreTestConfig(journalStoreTestConfig(t, journalPerfEndpoint, client))
		const window = 25 * time.Millisecond
		cfg.JournalS3.GroupWindow = window
		cfg.JournalS3.GroupPipeline = true
		owner := openJournalTestStore(t, cfg)
		entered, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		objects.setPut(func(_ http.ResponseWriter, r *http.Request, persist func()) {
			if strings.HasSuffix(r.URL.Path, promSequence("request", 1)) {
				close(entered)
				<-release
			}
			persist()
		})
		first := enqueuePipelineTestPoint(t, owner, 1, 0)
		time.Sleep(window)
		synctest.Wait()
		select {
		case <-entered:
		default:
			t.Fatal("first PUT did not start")
		}
		for timestamp := int64(2); timestamp <= 3; timestamp++ {
			synctest.Wait()
			select {
			case owner.writes <- promWrite{
				promRequest: promRequest{tenant: "one", batch: []prom.WriteSeries{{
					Name: "one.metric", Data: []points.Point{{Timestamp: timestamp}},
				}}},
				result: make(chan promWriteResult, 1),
			}:
			default:
				t.Fatalf("owner could not collect request %d while PUT was blocked", timestamp)
			}
		}
		select {
		case <-first:
			t.Fatal("first group acknowledged before the PUT was released")
		default:
		}
	})
}

func enqueuePipelineTestPoint(t *testing.T, owner *PrometheusStore, ts int64, value float64) <-chan promWriteResult {
	t.Helper()
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	result := make(chan promWriteResult, 1)
	select {
	case owner.writes <- promWrite{
		promRequest: promRequest{tenant: "one", batch: []prom.WriteSeries{{
			Name: name, Data: []points.Point{{Timestamp: ts, Value: value}},
		}}},
		result: result,
	}:
	case <-time.After(time.Second):
		t.Fatal("collector did not accept the request")
	}
	return result
}

func pipelineTestWait(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("journal PUT did not start")
	}
}

func pipelineTestResult(t *testing.T, result <-chan promWriteResult) error {
	t.Helper()
	select {
	case r := <-result:
		return errors.Join(r.rejected, r.err)
	case <-time.After(time.Second):
		t.Fatal("journal result did not arrive")
		return nil
	}
}

func TestPrometheusJournalPipelineOrderedDrainAndCrashRestore(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.JournalS3.GroupWindow = 25 * time.Millisecond
	cfg.JournalS3.GroupPipeline = true
	owner := openJournalTestStore(t, cfg)

	firstPUT, secondPUT := make(chan struct{}), make(chan struct{})
	firstReceipt, secondReceipt := make(chan struct{}), make(chan struct{})
	objects.setPut(func(_ http.ResponseWriter, r *http.Request, persist func()) {
		if strings.HasSuffix(r.URL.Path, promSequence("request", 1)) {
			persist()
			close(firstPUT)
			select {
			case <-firstReceipt:
			case <-r.Context().Done():
			}
			return
		}
		close(secondPUT)
		select {
		case <-secondReceipt:
			persist()
		case <-r.Context().Done():
		}
	})

	first := enqueuePipelineTestPoint(t, owner, 1, 0)
	pipelineTestWait(t, firstPUT)
	second := enqueuePipelineTestPoint(t, owner, 2, 0)
	third := enqueuePipelineTestPoint(t, owner, 3, 0)
	journalTestSamples(t, owner)
	select {
	case result := <-first:
		t.Fatalf("first group ACKed before its PUT receipt: %+v", result)
	case <-secondPUT:
		t.Fatal("second PUT overtook the first")
	default:
	}
	close(firstReceipt)
	pipelineTestWait(t, secondPUT)
	select {
	case result := <-first:
		if err := errors.Join(result.rejected, result.err); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("second PUT started before the first ACK")
	}
	journalTestSamples(t, owner, 0)
	select {
	case result := <-second:
		t.Fatalf("second group ACKed before its PUT receipt: %+v", result)
	default:
	}

	// Model power loss with the S3 state as of the blocked second PUT
	// and no local disk. Age the lease without changing the saved bytes.
	snapshot := objects.snapshot()
	const leaseKey = "prom-journal-v1/stream/owner"
	lease := snapshot[leaseKey]
	lease.modified = lease.modified.Add(-time.Hour)
	snapshot[leaseKey] = lease
	crash := httptest.NewServer(&journalObjectTestServer{objects: snapshot})
	t.Cleanup(crash.Close)
	cfg.Path = t.TempDir()
	cfg.JournalS3.Client.Endpoint = crash.URL
	cfg.JournalS3.RequireExisting = true
	cfg.BlockS3.Read.Client.Endpoint = crash.URL
	restored := openJournalTestStore(t, cfg)
	journalTestSamples(t, restored, 0)

	closed := make(chan error, 1)
	go func() { closed <- owner.Close() }()
	<-owner.stop
	select {
	case err := <-closed:
		t.Fatalf("shutdown abandoned the second PUT: %v", err)
	default:
	}
	close(secondReceipt)
	for _, result := range []<-chan promWriteResult{second, third} {
		if err := pipelineTestResult(t, result); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
}

func TestPrometheusJournalPipelineFailedGroup(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.JournalS3.GroupWindow = 5 * time.Millisecond
	cfg.JournalS3.GroupPipeline = true
	owner := openJournalTestStore(t, cfg)

	failedPUT, fail := make(chan struct{}), make(chan struct{})
	retryPUT, retry := make(chan struct{}), make(chan struct{})
	firstAttempt := true
	objects.setPut(func(w http.ResponseWriter, r *http.Request, persist func()) {
		if strings.HasSuffix(r.URL.Path, promSequence("request", 1)) {
			if firstAttempt {
				firstAttempt = false
				close(failedPUT)
				select {
				case <-fail:
				case <-r.Context().Done():
				}
				journalObjectError(w, http.StatusForbidden, "AccessDenied")
				return
			}
			close(retryPUT)
			select {
			case <-retry:
			case <-r.Context().Done():
				return
			}
		}
		persist()
	})

	first := enqueuePipelineTestPoint(t, owner, 1, 0)
	pipelineTestWait(t, failedPUT)
	second := enqueuePipelineTestPoint(t, owner, 2, 0)
	close(fail)
	pipelineTestWait(t, retryPUT)
	if err := pipelineTestResult(t, first); !errors.Is(err, errPromJournalRetry) {
		t.Fatalf("failed group got %v", err)
	}
	select {
	case result := <-second:
		t.Fatalf("later group completed across an unresolved journal failure: %+v", result)
	default:
	}
	journalTestSamples(t, owner)
	close(retry)
	if err := pipelineTestResult(t, second); err != nil {
		t.Fatal(err)
	}
	journalTestSamples(t, owner, 0, 0)
}
