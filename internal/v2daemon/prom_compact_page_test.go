package v2daemon

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const compactPageJournalPrefix = "prom-journal-v1/stream/request-"

// spec: Retiring 1000 compact journal objects uses 1 bulk delete and 3 listings without individual object probes.
func TestPerfPrometheusCompactProofPageRequests(t *testing.T) {
	for _, tc := range []struct {
		keys    int
		heads   int
		lists   int
		batches []int
	}{
		{1, 3, 0, []int{1}},
		{16, 0, 3, []int{16}},
		{999, 0, 3, []int{999}},
		{1000, 0, 3, []int{1000}},
		{1001, 3, 3, []int{1000, 1}},
	} {
		t.Run(fmt.Sprint(tc.keys), func(t *testing.T) {
			t.Parallel()
			var backend http.Handler
			var tracking bool
			var mu sync.Mutex
			var initial map[string]journalObject
			var lists, heads, gets, singles int
			var batches, intents []int
			journalCursors := make(map[string]bool)
			hook := func(r *http.Request, forward func() (*http.Response, error)) (*http.Response, error) {
				if !tracking {
					return forward()
				}
				query := r.URL.Query()
				var raw []byte
				if r.Method == http.MethodPost && query.Has("delete") ||
					r.Method == http.MethodPut && journalCursors[r.URL.Path] {
					var err error
					raw, err = io.ReadAll(r.Body)
					_ = r.Body.Close()
					if err != nil {
						return nil, err
					}
					r.Body = io.NopCloser(bytes.NewReader(raw))
				}
				mu.Lock()
				defer mu.Unlock()
				switch {
				case query.Get("list-type") == "2" && query.Get("prefix") == compactPageJournalPrefix &&
					len(query.Get("start-after")) == len(compactPageJournalPrefix)+19:
					lists++
				case strings.HasPrefix(r.URL.Path, "/archive/"+compactPageJournalPrefix):
					switch r.Method {
					case http.MethodHead:
						heads++
					case http.MethodGet:
						if _, candidate := initial[strings.TrimPrefix(r.URL.Path, "/archive/")]; candidate {
							gets++
						}
					case http.MethodDelete:
						singles++
					}
				case r.Method == http.MethodPut && journalCursors[r.URL.Path]:
					var cursor struct {
						Next, PageEnd int
						Results       []byte
					}
					if err := json.Unmarshal(raw, &cursor); err != nil {
						return nil, err
					}
					if cursor.PageEnd != 0 && len(cursor.Results) == 0 {
						intents = append(intents, cursor.PageEnd-cursor.Next)
					}
				case r.Method == http.MethodPost && query.Has("delete"):
					var batch struct {
						Objects []testObjectKey `xml:"Object"`
					}
					if err := xml.Unmarshal(raw, &batch); err != nil {
						return nil, err
					}
					if len(batch.Objects) != 0 && strings.HasPrefix(batch.Objects[0].Key, compactPageJournalPrefix) {
						batches = append(batches, len(batch.Objects))
						if len(intents) != len(batches) || intents[len(intents)-1] != len(batch.Objects) {
							t.Errorf("journal batch %v did not follow one durable intent: %v", batches, intents)
						}
						for _, ref := range batch.Objects {
							if want := initial[ref.Key].etag; !strings.HasPrefix(ref.Key, compactPageJournalPrefix) ||
								want == "" || ref.ETag != want || ref.VersionID != nil {
								t.Errorf("journal batch contains an unpinned reference: %+v", ref)
							}
						}
					}
				}
				return forward()
			}
			objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{
				additionalJournalGroups: max(0, tc.keys-4),
				wrap: func(next http.Handler) http.Handler {
					backend = next
					return next
				},
				configure: func(cfg *PrometheusConfig) {
					client := cfg.JournalS3.Client
					client.HTTPClient = retirementListTestClient(func(r *http.Request) (*http.Response, error) {
						response := httptest.NewRecorder()
						backend.ServeHTTP(response, r)
						return response.Result(), nil
					})
					client = retirementListTestEndpoint(t, client, hook)
					cfg.JournalS3.Client, cfg.BlockS3.Read.Client = client, client
				},
			})
			cfg.reclaim.budget.Keys = 4096
			p := openJournalTestStore(t, cfg)
			if tc.keys == 1 {
				require(t, p.publishCompactCheckpoint(t.Context()))
				drainCompactReclaim(t, objects, p, reclaimTestGrace)
				appendIncrementTestBatch(t, p, 45, 0x4012000000000000)
				require(t, p.Close())
				objects.advanceRetentionTime(2 * time.Second)
				p = openJournalTestStore(t, cfg)
			}
			initial = objects.snapshot()
			before := retirementReplies(t, p.Reader())
			require(t, p.publishCompactCheckpoint(t.Context()))
			for key, object := range objects.snapshot() {
				if !strings.Contains(key, "/plan/") || !strings.Contains(string(object.data), `"Phase":1`) {
					continue
				}
				journalCursors["/archive/"+key+"/cursor"] = true
			}
			require(t, p.reclaim.SweepCompactProofs(t.Context(), p.verifyRemoteRecoveryBase))
			objects.advanceRetentionTime(reclaimTestGrace)
			tracking = true
			require(t, p.reclaim.SweepCompactProofs(t.Context(), p.verifyRemoteRecoveryBase))
			tracking = false
			if !slices.Equal(intents, tc.batches) {
				t.Fatalf("journal intent sizes = %v, want %v", intents, tc.batches)
			}
			if lists != tc.lists || heads != tc.heads || gets != 0 || singles != 0 || !slices.Equal(batches, tc.batches) {
				t.Fatalf("journal LIST/HEAD/GET/single DELETE = %d/%d/%d/%d, bulk sizes %v; want %d/%d/0/0, %v",
					lists, heads, gets, singles, batches, tc.lists, tc.heads, tc.batches)
			}
			for key := range objects.snapshot() {
				if strings.HasPrefix(key, compactPageJournalPrefix) {
					t.Fatalf("journal key survived the ready sweep: %s", key)
				}
			}
			if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
				t.Fatal("sweep changed HTTP statuses or response bytes")
			}
			require(t, p.Close())
		})
	}
}

func TestPrometheusCompactProofPageQuarantinesChangedKey(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	p := openJournalTestStore(t, cfg)
	before := retirementReplies(t, p.Reader())
	require(t, p.publishCompactCheckpoint(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	key := reclaimTestJournal(2)
	replaced := objects.snapshot()[key]
	replaced.etag = `"changed-at-delete"`
	objects.mu.Lock()
	objects.deleteReplace = map[string]journalObject{key: replaced}
	objects.mu.Unlock()

	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("changed key was accepted")
	}
	assertQuarantine := func() {
		t.Helper()
		_, next, abandoned := reclaimTestCursor(t, objects)
		if next != 1 || !abandoned || compactProofDone(objects) {
			t.Fatalf("changed key allowed proof advancement: next=%d abandoned=%t", next, abandoned)
		}
		for name, obj := range objects.snapshot() {
			switch {
			case strings.HasPrefix(name, compactPageJournalPrefix):
				if name != key || obj.etag != replaced.etag || !bytes.Equal(obj.data, replaced.data) {
					t.Fatalf("wrong journal survivor: %q, etag %q", name, obj.etag)
				}
			case strings.HasSuffix(name, "/cursor") && bytes.Contains(obj.data, []byte(`"Abandoned":true`)):
				var cursor struct {
					PageEnd, ResultsFrom int
					Results              []byte
				}
				require(t, json.Unmarshal(obj.data, &cursor))
				// Deleted, precondition failed, deleted, deleted, in plan order.
				if cursor.PageEnd != 4 || cursor.ResultsFrom != 0 || !bytes.Equal(cursor.Results, []byte{0x5d}) {
					t.Fatalf("incorrect durable per-key outcomes: %+v", cursor)
				}
			}
		}
		if objects.snapshot()[key].etag != replaced.etag {
			t.Fatal("the replacement was removed")
		}
	}
	assertQuarantine()
	crashRetirementOwner(t, objects, p)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("restart ignored the quarantined cursor")
	}
	assertQuarantine()
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("partial sweep changed HTTP statuses or response bytes")
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofPageFallsBackToConditionalSingles(t *testing.T) {
	var mu sync.Mutex
	attempts := make(map[string]string)
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{
		wrap: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
					journalObjectError(w, http.StatusNotImplemented, "NotImplemented")
					return
				}
				next.ServeHTTP(w, r)
			})
		},
		configure: func(cfg *PrometheusConfig) {
			client := retirementListTestEndpoint(t, cfg.JournalS3.Client, func(r *http.Request, forward func() (*http.Response, error)) (*http.Response, error) {
				if r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/archive/"+compactPageJournalPrefix) {
					mu.Lock()
					key := strings.TrimPrefix(r.URL.Path, "/archive/")
					if _, seen := attempts[key]; seen {
						t.Errorf("duplicate single delete of %q", key)
					}
					attempts[key] = r.Header.Get("If-Match")
					mu.Unlock()
				}
				return forward()
			})
			cfg.JournalS3.Client, cfg.BlockS3.Read.Client = client, client
		},
	})
	initial := objects.snapshot()
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompactCheckpoint(t.Context()))
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	if len(attempts) != 4 {
		t.Fatalf("fallback attempted %v, want four journal keys", attempts)
	}
	survivors := objects.snapshot()
	for key, tag := range attempts {
		if tag == "" || tag != initial[key].etag {
			t.Fatalf("fallback %q sent %q, want original %q", key, tag, initial[key].etag)
		}
		if _, ok := survivors[key]; ok {
			t.Fatalf("fallback did not remove %q", key)
		}
	}
	require(t, p.Close())
}
