package mimirblocks

import (
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"
)

type staleListingBucket struct {
	Bucket
	keys []string
}

func (b staleListingBucket) List(context.Context, string) ([]string, error) { return b.keys, nil }

func TestLiveScanDropsMissingMetadata(t *testing.T) {
	dir := t.TempDir()
	existing := filepath.Base(filepath.Dir(s3TestBlock(t, dir, "survivor")))
	const gone = "00000000000000000000000002"
	source, err := OpenBlockSource(t.Context(), dir, nil, SyncConfig{
		SyncInterval: time.Hour, ScanIfIndexMissing: true,
	}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.Close() })
	source.bucket = staleListingBucket{source.bucket, []string{gone + "/meta.json", existing + "/meta.json"}}
	snapshot, err := source.Sync(t.Context(), nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closeBlocks(snapshot.Blocks) })
	if snapshot.scanTime.IsZero() || len(snapshot.Blocks) != 1 || snapshot.byID[existing] == nil {
		t.Fatalf("scan published %d blocks, existing %v", len(snapshot.Blocks), snapshot.byID[existing] != nil)
	}
	if got := source.DiscoveryCounts(); got.MetaGets != 2 || got.MissingBlocks != 1 {
		t.Fatalf("scan discovery counts: %+v", got)
	}
}

// spec: Mimir discovery fetches metadata for 3 blocks at once when scanning 7 blocks with a 3-worker limit.
func TestPerfMetadataConcurrencyBound(t *testing.T) {
	for _, concurrency := range []int{1, 3} {
		t.Run(fmt.Sprint(concurrency), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const blocks = 7
				files := make([]blockFiles, blocks)
				var want []blockFiles
				for i := range files {
					files[i].id = fmt.Sprint(i)
					if i != 1 {
						want = append(want, files[i])
					}
				}
				started := make(chan struct{}, blocks)
				finished := make(chan struct{}, blocks)
				resume := make(chan struct{})
				counts := &blockDiscovery{}
				var got []blockFiles
				var err error
				go func() {
					got, err = fetchBlockMetadata(t.Context(), files, concurrency, counts, func(_ context.Context, file *blockFiles) error {
						started <- struct{}{}
						<-resume
						finished <- struct{}{}
						if file.id == "1" {
							return fs.ErrNotExist
						}
						return nil
					})
				}()
				synctest.Wait()
				inFlight := len(started)
				close(resume)
				synctest.Wait()
				if inFlight != concurrency || len(finished) != blocks {
					t.Fatalf("in-flight %d, finished %d", inFlight, len(finished))
				}
				if err != nil || !reflect.DeepEqual(got, want) || counts.missingBlocks.Load() != 1 {
					t.Fatalf("metadata result %+v, %v, missing %d", got, err, counts.missingBlocks.Load())
				}
			})
		})
	}
}
