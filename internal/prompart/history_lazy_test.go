package prompart

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/mimirblocks"
)

func TestHistoryLazyS3MatchesEager(t *testing.T) {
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
	}
	open := func(syncInterval time.Duration) *HistoryReader {
		t.Helper()
		s3 := cfg
		s3.CacheDir = t.TempDir()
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
	for _, req := range []prom.SelectRequest{
		{Tenant: testTenant, Start: 0, End: 30, Label: prom.NameLabel},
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
