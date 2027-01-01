package v2daemon

import (
	"bytes"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPrometheusCatalogPublicationOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			if enabled {
				cfg.RemoteRetention = prompart.S3RetentionObserve
				cfg.BlockS3.CatalogPrefix = "compact"
			}
			useCatalogJournalTestServer(t, objects, &cfg)

			owner := openJournalTestStore(t, cfg)
			if err := appendJournalTestPoint(t, owner, 1, math.Float64bits(4)); err != nil {
				t.Fatal(err)
			}
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			snapshot := objects.snapshot()
			const namespace = "prom-query-catalog-v1/"
			if !enabled {
				for key := range snapshot {
					if strings.HasPrefix(key, namespace) {
						t.Fatalf("off mode published %q", key)
					}
				}
				return
			}
			const pointer = namespace + "compact/current"
			if len(snapshot[pointer].data) == 0 {
				t.Fatal("checkpointed seal did not publish a catalog")
			}
			read := cfg.BlockS3.Read
			read.BlockUploadsPrefix, read.CatalogPrefix = "", "compact"
			reader, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			rows, err := reader.Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 1, End: 1})
			if err != nil || len(rows) != 1 || len(rows[0].Samples) != 1 || rows[0].Samples[0].Value != 4 {
				t.Fatalf("catalog read after owner close: %+v, %v", rows, err)
			}
		})
	}
}

func useCatalogJournalTestServer(t *testing.T, objects *journalObjectTestServer, cfg *PrometheusConfig, wrap ...func(http.Handler) http.Handler) {
	t.Helper()
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/archive/")
		if source := r.Header.Get("X-Amz-Copy-Source"); source != "" {
			name, err := url.PathUnescape(source)
			if err != nil {
				journalObjectError(w, 400, "InvalidArgument")
				return
			}
			name = strings.TrimPrefix(strings.TrimPrefix(name, "/"), "archive/")
			objects.mu.Lock()
			defer objects.mu.Unlock()
			if _, exists := objects.objects[key]; exists {
				journalObjectError(w, 412, "PreconditionFailed")
				return
			}
			source, found := objects.objects[name]
			if !found {
				journalObjectError(w, 404, "NoSuchKey")
				return
			}
			objects.objects[key] = source
			fmt.Fprintf(w, "<CopyObjectResult><ETag>%s</ETag></CopyObjectResult>", source.etag)
			return
		}
		if r.Method == http.MethodGet && r.Header.Get("Range") != "" {
			objects.mu.Lock()
			object, found := objects.objects[key]
			objects.mu.Unlock()
			if !found {
				journalObjectError(w, 404, "NoSuchKey")
				return
			}
			http.ServeContent(w, r, key, object.modified, bytes.NewReader(object.data))
			return
		}
		objects.ServeHTTP(w, r)
	})
	for _, with := range wrap {
		handler = with(handler)
	}
	if _, inProcess := cfg.JournalS3.Client.HTTPClient.(compactReclaimTestClient); inProcess {
		client := compactReclaimHTTPClient(handler)
		cfg.BlockS3.Read.Client.HTTPClient, cfg.JournalS3.Client.HTTPClient = client, client
		return
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	cfg.BlockS3.Read.Client.Endpoint, cfg.JournalS3.Client.Endpoint = server.URL, server.URL
}
