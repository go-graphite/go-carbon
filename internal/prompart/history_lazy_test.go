package prompart

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/mimirblocks"
)

func TestHistoryLazyS3MatchesEager(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir := filepath.Join(root, "bucket", "tenant")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	first := createHistoryBlock(t, dir, 1, "first", 10)
	second := createHistoryBlock(t, dir, 2, "second", 20)
	publishHistoryIndex(t, dir, 2, time.Now(), []historyIndexBlock{first, second})
	endpoint := s3fixture.Open(t, root)
	cfg := mimirblocks.S3Config{
		Client: endpoint.Client, Bucket: "bucket", Prefix: "tenant",
		HeaderCacheBytes: 64 << 10, IndexSectionsCacheBytes: 1 << 20,
		BlockOpenConcurrency: 2,
	}
	started := make(chan struct{}, 2)
	proceed := make(chan struct{})
	defer func() {
		if proceed != nil {
			close(proceed)
		}
	}()
	open := func(syncInterval time.Duration) *HistoryReader {
		t.Helper()
		s3 := cfg
		s3.CacheDir = t.TempDir()
		if syncInterval != 0 {
			client, ready := s3.Client.HTTPClient, proceed
			s3.Client.HTTPClient = historyObjectClient(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/index") {
					select {
					case <-ready:
					default:
						started <- struct{}{}
						select {
						case <-ready:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
				}
				return client.Do(r)
			})
		}
		reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
			testTenant: {S3Bucket: &s3, Sync: mimirblocks.SyncConfig{SyncInterval: syncInterval}},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := reader.Close(); err != nil {
				t.Error(err)
			}
		})
		return reader
	}
	lazy := open(time.Hour)
	eager := open(0)
	ctx := t.Context()
	limits := prom.QueryLimits{}
	wide := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 30, Label: prom.NameLabel}
	queryCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	type result struct {
		rows []prom.SelectSeries
		err  error
	}
	done := make(chan result, 1)
	go func() {
		rows, err := lazy.SelectWithLimits(queryCtx, wide, limits)
		done <- result{rows, err}
	}()
	for range 2 {
		select {
		case <-started:
		case <-queryCtx.Done():
			t.Fatal("Select did not start both opens concurrently")
		}
	}
	close(proceed)
	proceed = nil
	got := <-done
	want, err := eager.SelectWithLimits(ctx, wide, limits)
	if got.err != nil || err != nil || !reflect.DeepEqual(got.rows, want) {
		t.Fatalf("cold select: lazy=%v, %v; eager=%v, %v", got.rows, got.err, want, err)
	}
	for _, req := range []prom.SelectRequest{
		wide,
		{Tenant: testTenant, Start: 20, End: 20, Label: prom.NameLabel},
		{Tenant: testTenant, Start: 21, End: 30, Label: prom.NameLabel},
	} {
		got, gotErr := lazy.SelectWithLimits(ctx, req, limits)
		want, wantErr := eager.SelectWithLimits(ctx, req, limits)
		if gotErr != nil || wantErr != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("select for %v: lazy=%v, %v; eager=%v, %v", req, got, gotErr, want, wantErr)
		}
		gotLabels, gotErr := lazy.DiscoverLabels(ctx, req, limits)
		wantLabels, wantErr := eager.DiscoverLabels(ctx, req, limits)
		if gotErr != nil || wantErr != nil || !reflect.DeepEqual(gotLabels, wantLabels) {
			t.Fatalf("discover for %v: lazy=%v, %v; eager=%v, %v", req, gotLabels, gotErr, wantLabels, wantErr)
		}
		gotChunks, gotBytes, gotErr := lazy.SelectSourceChunks(ctx, req, limits, 0)
		wantChunks, wantBytes, wantErr := eager.SelectSourceChunks(ctx, req, limits, 0)
		if gotErr != nil || wantErr != nil || gotBytes != wantBytes || !reflect.DeepEqual(gotChunks, wantChunks) {
			t.Fatalf("source chunks for %v: lazy=%v, %d, %v; eager=%v, %d, %v", req, gotChunks, gotBytes, gotErr, wantChunks, wantBytes, wantErr)
		}
	}
}
