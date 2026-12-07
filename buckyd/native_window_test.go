package buckyd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestNativeWindowPullCanary(t *testing.T) {
	source, donor := newNativeTestService(t)
	var exports atomic.Int64
	handler := source.Handler()
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/native/export" {
			exports.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer remote.Close()
	root := token(t, source.secret, []string{"*"}, []string{"*"})
	post := func(s *Service, path string, body any) *httptest.ResponseRecorder {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
		req.Header.Set(authHeader, root)
		res := httptest.NewRecorder()
		s.Handler().ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatal(path, res.Code, res.Body.String())
		}
		return res
	}
	ctx := context.Background()
	names := []string{"canary.first", "canary.second", "canary.third", "canary.fourth"}
	for _, name := range names {
		c := chunkstore.MetricConfig{Name: name, AggregationMethod: chunkstore.Sum, Retentions: []chunkstore.Retention{{Step: 1, Count: 100}}}
		if _, err := donor.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
		if err := donor.UpdateMany(ctx, name, []chunkstore.Point{{Timestamp: 9960, Value: 4}}); err != nil {
			t.Fatal(err)
		}
	}
	var session struct{ ID string }
	if err := json.Unmarshal(post(source, "/v1/native/source", struct{ CommittedWindow bool }{true}).Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{windowOff, windowShadow, windowDirect} {
		t.Run(mode, func(t *testing.T) {
			destination, target := newNativeTestService(t)
			destination.config.NativeWindowCommit = mode
			destination.config.NativeWindowSource = remote.URL
			destination.config.NativeWindowFrom, destination.config.NativeWindowUntil = 9950, 9980
			destination.config.NativeWindowMaxRanges = 1
			destination.nativeWindow.deadline = time.Now().Add(time.Minute)
			occupancy := .26
			destination.SetNativeWindowCache(func() (float64, bool) { return occupancy, true })
			pull := func(i int, exact bool) chunkstore.NativeReceipt {
				t.Helper()
				window := &chunkstore.NativeWindow{From: 9950, Until: 9980}
				if !exact {
					window.Until++
				}
				r := chunkstore.NativeRange{Operation: strings.Repeat("1", 64), Plan: strings.Repeat("2", 64),
					Stream: fmt.Sprintf("%064x", i+3), Source: remote.URL, End: 1, Names: names[i : i+1], Combine: true, Window: window}
				res := post(destination, "/v1/native/pull", nativePullRequest{Range: r, Session: session.ID})
				var receipt chunkstore.NativeReceipt
				if err := json.Unmarshal(res.Body.Bytes(), &receipt); err != nil || receipt.Validate() != nil || receipt.CopiedCount != 1 {
					t.Fatal(receipt, err)
				}
				return receipt
			}
			pull(0, true) // high cache, so use stock
			occupancy = .19
			pull(1, false) // different window, so use stock
			before := exports.Load()
			receipt := pull(2, true)
			stats := target.NativeWindowStats()
			if mode == windowDirect && (stats.Ranges != 1 || stats.Copies != 1 || len(receipt.Tables) != 0) {
				t.Fatal("direct did not publish the scoped range", stats, receipt)
			}
			if mode == windowShadow && (stats.Ranges != 0 || stats.ShadowRanges != 1 || stats.ShadowNames != 1 || stats.ShadowDifferences != 0) {
				t.Fatal("shadow did not compare the scoped range", stats)
			}
			wantExports := int64(1)
			if mode == windowShadow {
				wantExports = 2
			}
			if exports.Load()-before != wantExports {
				t.Fatal("unexpected number of donor reads")
			}
			before = exports.Load()
			again := pull(2, true)
			if exports.Load() != before || again.Identity != receipt.Identity || again.Digest != receipt.Digest {
				t.Fatal("duplicate receipt reopened the donor")
			}
			pull(3, true) // budget spent, so use stock
			if got := target.NativeWindowStats(); got.Ranges != stats.Ranges || got.ShadowRanges != stats.ShadowRanges {
				t.Fatal("canary exceeded its quota", got)
			}
		})
	}
}
