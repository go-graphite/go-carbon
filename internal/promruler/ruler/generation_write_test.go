package ruler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
)

func TestRulerGenerationTransport(t *testing.T) {
	type request struct {
		stamp, auth string
		body        []byte
	}
	calls := make(chan request, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		stamp := r.Header.Get(rulergen.Header)
		calls <- request{stamp, r.Header.Get("Authorization"), body}
		if stamp == "" {
			return
		}
		identity, err := rulergen.Parse(stamp)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch {
		case identity.Batch == 1 && r.Header.Get("Retry-Attempt") == "":
			http.Error(w, "lost ACK", http.StatusServiceUnavailable)
		case identity.Batch == 3:
			http.Error(w, rulergen.ErrStale.Error(), http.StatusConflict)
		}
	}))
	t.Cleanup(server.Close)
	path := filepath.Join(t.TempDir(), "publisher-token")
	if err := os.WriteFile(path, []byte("publisher\n"), 0600); err != nil {
		t.Fatal(err)
	}
	endpoint, err := parseEndpoint(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	limits := writeBatchLimits{samples: 1, bytes: 4096}
	sink, err := newRemoteSink(endpoint, "tenant", time.Second, limits, path, true)
	if err != nil {
		t.Fatal(err)
	}
	tick := time.Now()
	deadline := tick.Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	e := &Evaluator{opts: Options{WriteRulerGenerations: true}, writer: sink}
	w := &worker{lease: rulelease.Token{Key: "group", Epoch: 7}}
	ctx, err = e.rulerWriteContext(ctx, w, tick)
	if err != nil {
		t.Fatal(err)
	}
	appendSamples := func(s *remoteSink, ctx context.Context, values ...float64) error {
		t.Helper()
		a := s.Appender(ctx)
		for _, v := range values {
			if _, err := a.Append(0, labels.FromStrings("__name__", "metric"), tick.UnixMilli(), v); err != nil {
				t.Fatal(err)
			}
		}
		return a.Commit()
	}
	if err := appendSamples(sink, ctx, 1, 2); err != nil {
		t.Fatal(err)
	}
	if err := appendSamples(sink, ctx, 3, 4); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("permanent rejection = %v", err)
	}

	plain, err := newRemoteSink(endpoint, "tenant", time.Second, limits, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := appendSamples(plain, t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 6 {
		t.Fatalf("unexpected sends: %d", len(calls))
	}
	var first request
	for i, ordinal := range []uint64{0, 1, 1, 2, 3} {
		got := <-calls
		want := rulergen.Stamp{Group: sha256.Sum256([]byte("group")), Epoch: 7, Tick: tick.UnixNano(),
			Batch: ordinal, Expires: deadline.UnixNano()}
		if got.auth != "Bearer publisher" || got.stamp != want.String() {
			t.Fatalf("send %d = %s %s, want %s and bearer role", i, got.stamp, got.auth, want.String())
		}
		switch i {
		case 0:
			if raw, err := snappy.Decode(nil, got.body); err != nil || len(raw) != 0 {
				t.Fatalf("activation body: %x %v", raw, err)
			}
		case 1:
			first = got
		case 2:
			if !bytes.Equal(first.body, got.body) {
				t.Fatal("retry changed the stamped payload")
			}
		}
	}
	if got := <-calls; got.stamp != "" || got.auth != "" || !bytes.Equal(got.body, first.body) {
		t.Fatal("switch-off changed the ordinary remote-write batch")
	}
}
