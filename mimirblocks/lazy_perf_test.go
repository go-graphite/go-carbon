package mimirblocks

import (
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

// spec: Mimir history gives foreground demand at least half a second after publication before starting background warming, and starts warming within 2 seconds.
func TestPerfLazyWarmDelay(t *testing.T) {
	cacheDir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		const foreground, warmBy = 500 * time.Millisecond, 2 * time.Second
		opens := make(chan time.Time, 1)
		bucket, err := NewS3Bucket(t.Context(), s3store.Config{
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			HTTPClient: testHTTPClient(func(request *http.Request) (*http.Response, error) {
				if request.Method == http.MethodHead && strings.HasSuffix(request.URL.Path, "/index") {
					select {
					case opens <- time.Now():
					default:
					}
				}
				return &http.Response{StatusCode: http.StatusForbidden, Body: http.NoBody}, nil
			}),
		}, "bucket", "tenant")
		if err != nil {
			t.Fatal(err)
		}
		cache, err := newLazyBlocks(bucket, S3Config{CacheDir: cacheDir}, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := cache.close(); err != nil {
				t.Error(err)
			}
		}()
		source := &BlockSource{lazy: cache}
		block := &Block{lazy: &lazyBlock{source: cache, files: blockFiles{id: "fixture"}}}
		start := time.Now()
		source.Warm(&BlockSnapshot{Blocks: []*Block{block}})
		time.Sleep(warmBy)
		synctest.Wait()
		select {
		case opened := <-opens:
			if elapsed := opened.Sub(start); elapsed < foreground || elapsed > warmBy {
				t.Fatalf("warming opened an index after %s, want between %s and %s", elapsed, foreground, warmBy)
			}
		default:
			t.Fatal("warming did not open an index within 2 seconds of publication")
		}
	})
}
