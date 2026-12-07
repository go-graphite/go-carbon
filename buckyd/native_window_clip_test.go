package buckyd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestNativeWindowHTTPRetentionClip(t *testing.T) {
	ctx := context.Background()
	source, donor := newNativeTestService(t) // Store clock is 10000.
	cfg := chunkstore.MetricConfig{Name: "window.clip", AggregationMethod: chunkstore.Sum,
		Retentions: []chunkstore.Retention{{Step: 1, Count: 100}, {Step: 10, Count: 100}}}
	window := &chunkstore.NativeWindow{From: 9800, Until: 9960}
	names := []string{cfg.Name}
	makeSnapshot := func(fine, coarse []chunkstore.Point) chunkstore.Snapshot {
		return chunkstore.Snapshot{Metadata: chunkstore.Metadata{MetricConfig: cfg},
			Archives: []chunkstore.Archive{{Retention: cfg.Retentions[0], Points: fine}, {Retention: cfg.Retentions[1], Points: coarse}}}
	}
	var donorFine, owners []chunkstore.Point
	for ts := int64(9880); ts < 9900; ts++ {
		donorFine = append(donorFine, chunkstore.Point{Timestamp: ts, Value: float64(ts)})
		owners = append(owners, chunkstore.Point{Timestamp: ts + 100, Value: 42})
	}
	edge := chunkstore.Point{Timestamp: 9900, Value: math.SmallestNonzeroFloat64}
	equal := chunkstore.Point{Timestamp: 9905, Value: math.Copysign(0, -1)}
	donorFine = append(donorFine, edge, chunkstore.Point{Timestamp: equal.Timestamp, Value: 7})
	donorCoarse := chunkstore.Point{Timestamp: 9880, Value: 13}
	targetCoarse := chunkstore.Point{Timestamp: 9970, Value: 23}
	if _, err := donor.CreateFromSnapshot(ctx, makeSnapshot(donorFine, []chunkstore.Point{donorCoarse})); err != nil {
		t.Fatal(err)
	}
	signed := token(t, source.secret, []string{"*"}, []string{"*"})
	post := func(handler http.Handler, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
		r.Header.Set(authHeader, signed)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s HTTP %d: %s", path, w.Code, w.Body)
		}
		return w
	}
	var session struct{ ID string }
	if err := json.Unmarshal(post(source.Handler(), "/v1/native/source", struct{ CommittedWindow bool }{true}).Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	// This is the pre-upgrade export request shape. The upgraded donor must
	// still return the untrimmed wire and its original stream window.
	type oldExportRequest struct {
		Session string
		Names   []string
		Window  *chunkstore.NativeWindow
	}
	untrimmed := post(source.Handler(), "/v1/native/export", oldExportRequest{session.ID, names, window}).Body.Len()
	for _, tc := range []struct {
		oldDonor      bool
		skipRetention uint32
	}{{false, 0}, {true, 0}, {false, 100}, {true, 100}} {
		destination, target := newNativeTestService(t)
		destination.config.NativeWindowSkipRetention = tc.skipRetention
		snap := makeSnapshot(append([]chunkstore.Point{equal}, owners...), []chunkstore.Point{targetCoarse})
		if _, err := target.CreateFromSnapshot(ctx, snap); err != nil {
			t.Fatal(err)
		}
		handler := source.Handler()
		remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.oldDonor && r.URL.Path == "/v1/native/export" {
				// Old donors decode JSON into this shape and ignore unknown fields.
				var old oldExportRequest
				if err := json.NewDecoder(r.Body).Decode(&old); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				raw, err := json.Marshal(old)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(raw))
			}
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(remote.Close)
		request := nativePullRequest{Session: session.ID, Range: chunkstore.NativeRange{
			Operation: strings.Repeat("1", 64), Plan: strings.Repeat("2", 64), Stream: strings.Repeat("3", 64),
			Source: remote.URL, End: 1, Names: names, Combine: true, Window: window,
		}}
		response := post(destination.Handler(), "/v1/native/pull", request)
		var receipt chunkstore.NativeReceipt
		if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil {
			t.Fatal(err)
		}
		t.Logf("old donor=%t skip retention=%d: copied=%d deferred=%d wire bytes=%d", tc.oldDonor, tc.skipRetention, receipt.CopiedCount, receipt.DeferredCount, receipt.Bytes)
		if err := receipt.Validate(); err != nil || receipt.CopiedCount != 1 || receipt.DeferredCount != 0 {
			t.Fatal(receipt, err)
		}
		if tc.oldDonor && receipt.Bytes != int64(untrimmed) || !tc.oldDonor && receipt.Bytes >= int64(untrimmed) {
			t.Fatalf("unexpected wire length %d versus old request's %d", receipt.Bytes, untrimmed)
		}
		got, err := target.Snapshot(ctx, cfg.Name)
		if err != nil {
			t.Fatal(err)
		}
		want := makeSnapshot(append([]chunkstore.Point{edge, equal}, owners...), []chunkstore.Point{donorCoarse, targetCoarse})
		if tc.skipRetention != 0 {
			want.Archives[0] = snap.Archives[0]
			if len(receipt.ShortRetentionSkipped) != 1 || receipt.ShortRetentionSkipped[0] != 1 {
				t.Fatal(receipt)
			}
		} else if len(receipt.ShortRetentionSkipped) != 0 {
			t.Fatal(receipt)
		}
		if err := chunkstore.EqualSnapshots(want, got); err != nil {
			t.Fatal(err)
		}
		destination.config.NativeWindowSkipRetention ^= 100
		request.Session = "expired"
		replay := post(destination.Handler(), "/v1/native/pull", request)
		if !bytes.Equal(response.Body.Bytes(), replay.Body.Bytes()) {
			t.Fatal("receipt replay differs from the original response")
		}
	}
}
