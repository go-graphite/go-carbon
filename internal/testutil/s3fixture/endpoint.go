// Package s3fixture serves test files as a read-only, path-style S3 bucket.
package s3fixture

import (
	"encoding/xml"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type Endpoint struct {
	Client     s3store.Config
	IndexGets  atomic.Int64
	WholeIndex atomic.Int64
	MaxRange   atomic.Int64
}

func Open(t testing.TB, dir string) *Endpoint {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	e := &Endpoint{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{bucket}", func(w http.ResponseWriter, r *http.Request) {
		listObjects(w, r, root)
	})
	mux.HandleFunc("GET /{bucket}/{key...}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		if r.Method == http.MethodGet {
			if strings.HasSuffix(key, "/index") {
				e.IndexGets.Add(1)
				if r.Header.Get("Range") == "" {
					e.WholeIndex.Add(1)
				}
			}
			var start, end int64
			if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err == nil {
				n := end - start + 1
				for old := e.MaxRange.Load(); n > old && !e.MaxRange.CompareAndSwap(old, n); old = e.MaxRange.Load() {
				}
			}
		}
		file, err := root.Open(r.PathValue("bucket") + "/" + key)
		if err != nil {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		defer file.Close()
		info, err := file.Stat()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("ETag", strconv.Quote(fmt.Sprintf("%d-%d", info.ModTime().UnixNano(), info.Size())))
		http.ServeContent(w, r, key, time.Time{}, file)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	e.Client = s3store.Config{
		Region: "us-east-1", Endpoint: server.URL, PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("example", "example", ""),
		HTTPClient:  server.Client(),
	}
	return e
}

// Two objects per page keeps pagination under test even for small fixtures.
func listObjects(w http.ResponseWriter, r *http.Request, root *os.Root) {
	type object struct{ Key string }
	type listing struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		Contents              []object `xml:"Contents"`
		IsTruncated           bool
		NextContinuationToken string `xml:",omitempty"`
	}
	var out listing
	bucket := r.PathValue("bucket")
	prefix := r.URL.Query().Get("prefix")
	token := r.URL.Query().Get("continuation-token")
	err := fs.WalkDir(root.FS(), bucket, func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		key := strings.TrimPrefix(name, bucket+"/")
		if !d.IsDir() && strings.HasPrefix(key, prefix) && key > token {
			if len(out.Contents) == 2 {
				out.IsTruncated = true
				out.NextContinuationToken = out.Contents[1].Key
				return fs.SkipAll
			}
			out.Contents = append(out.Contents, object{key})
		}
		return nil
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(out)
}
