package prompart

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type publicationS3 struct {
	mu           sync.Mutex
	objects      map[string][]byte
	puts         []string
	gets         []string
	lists        []publicationList
	fault        func(http.ResponseWriter, *http.Request, string, bool) bool
	now          func() time.Time
	read         func(http.ResponseWriter, *http.Request, string, []byte)
	md5ETags     bool
	opaqueETags  map[string]string
	listPageSize int
}

type publicationList struct {
	prefix, delimiter, after string
}

func (s *publicationS3) endpoint(t testing.TB, inProcess ...bool) S3ReadConfig {
	t.Helper()
	s.objects = make(map[string][]byte)
	config := S3ReadConfig{
		Bucket: testS3Bucket, BlockUploadsPrefix: "upload-test", RefreshInterval: time.Hour,
		Client: s3store.Config{Region: "us-east-1", Endpoint: "http://archive.invalid", PathStyle: true,
			Credentials: credentials.NewStaticCredentialsProvider("upload", "fixture", "")},
	}
	if len(inProcess) > 0 && inProcess[0] {
		config.Client.HTTPClient = sealTestHTTP(func(request *http.Request) (*http.Response, error) {
			if request.Body != nil {
				defer request.Body.Close()
			}
			response := httptest.NewRecorder()
			response.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
			s.serve(response, request)
			return response.Result(), request.Context().Err()
		})
	} else {
		srv := httptest.NewServer(http.HandlerFunc(s.serve))
		t.Cleanup(srv.Close)
		config.Client.Endpoint, config.Client.HTTPClient = srv.URL, srv.Client()
	}
	return config
}

func (s *publicationS3) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	now := s.now
	s.mu.Unlock()
	if now != nil {
		w.Header().Set("Date", now().UTC().Format(http.TimeFormat))
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/"+testS3Bucket+"/")
	if !ok && r.URL.Path != "/"+testS3Bucket {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		s.mu.Lock()
		raw := s.objects[key]
		if r.URL.Query().Get("list-type") == "2" {
			query := r.URL.Query()
			list := publicationList{query.Get("prefix"), query.Get("delimiter"), query.Get("start-after")}
			s.lists = append(s.lists, list)
			token := query.Get("continuation-token")
			var keys []string
			common := make(map[string]bool)
			for key := range s.objects {
				relative, found := strings.CutPrefix(key, list.prefix)
				if !found || key <= max(list.after, token) {
					continue
				}
				if before, _, found := strings.Cut(relative, list.delimiter); list.delimiter != "" && found {
					common[list.prefix+before+list.delimiter] = true
					continue
				}
				keys = append(keys, key)
			}
			defer s.mu.Unlock()
			slices.Sort(keys)
			next := ""
			if s.listPageSize > 0 && len(keys) > s.listPageSize {
				keys = keys[:s.listPageSize]
				next = keys[len(keys)-1]
			}
			_, _ = fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated><KeyCount>%d</KeyCount>", next != "", len(keys)+len(common))
			for _, field := range []struct{ name, value string }{{"ContinuationToken", token}, {"NextContinuationToken", next}} {
				if field.value != "" {
					_, _ = fmt.Fprintf(w, "<%s>", field.name)
					_ = xml.EscapeText(w, []byte(field.value))
					_, _ = fmt.Fprintf(w, "</%s>", field.name)
				}
			}
			for _, name := range keys {
				_, _ = fmt.Fprint(w, "<Contents><Key>")
				_ = xml.EscapeText(w, []byte(name))
				_, _ = fmt.Fprintf(w, "</Key><Size>%d</Size><ETag>", len(s.objects[name]))
				_ = xml.EscapeText(w, []byte(s.etag(name, s.objects[name])))
				_, _ = fmt.Fprint(w, "</ETag></Contents>")
			}
			for name := range common {
				_, _ = fmt.Fprintf(w, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", name)
			}
			_, _ = fmt.Fprint(w, "</ListBucketResult>")
			return
		}
		if strings.HasPrefix(key, catalogRoot) {
			s.gets = append(s.gets, key)
		}
		read, etag := s.read, s.etag(key, raw)
		s.mu.Unlock()
		if raw == nil {
			publicationHTTPError(w, 404, "NoSuchKey")
			return
		}
		if read != nil {
			read(w, r, key, raw)
		}
		w.Header().Set("ETag", etag)
		http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(raw))
		return
	}
	match := r.Header.Get("If-Match")
	if r.Method != http.MethodPut || (r.Header.Get("If-None-Match") != "*" &&
		(match == "" || !strings.HasSuffix(key, "/current") && !strings.HasSuffix(key, "/retention"))) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if copyKey := r.Header.Get("X-Amz-Copy-Source"); copyKey != "" {
		s.copyCatalogObject(w, key, copyKey)
		return
	}
	raw, err := io.ReadAll(r.Body)
	digest := sha256.Sum256(raw)
	if err != nil || r.Header.Get("X-Amz-Checksum-Sha256") != base64.StdEncoding.EncodeToString(digest[:]) {
		publicationHTTPError(w, 400, "BadDigest")
		return
	}
	s.mu.Lock()
	fault := s.fault
	s.mu.Unlock()
	if fault != nil && fault(w, r, key, false) {
		return
	}
	s.mu.Lock()
	old, exists := s.objects[key]
	precondition := !exists && match == "" || exists && match == s.etag(key, old)
	if precondition {
		s.objects[key] = raw
		s.puts = append(s.puts, key)
		if s.md5ETags {
			w.Header().Set("ETag", s.etag(key, raw))
			w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(digest[:]))
		}
	}
	s.mu.Unlock()
	if !precondition {
		publicationHTTPError(w, 412, "PreconditionFailed")
	} else if fault == nil || !fault(w, r, key, true) {
		w.WriteHeader(http.StatusOK)
	}
}

func publicationETag(raw []byte) string { return fmt.Sprintf("\"%x\"", sha256.Sum256(raw)) }

func (s *publicationS3) etag(key string, raw []byte) string {
	if tag, ok := s.opaqueETags[key]; ok {
		return tag
	}
	if s.md5ETags {
		return fmt.Sprintf("\"%x\"", md5.Sum(raw))
	}
	return publicationETag(raw)
}

func (s *publicationS3) copyCatalogObject(w http.ResponseWriter, key, copySource string) {
	source, err := url.PathUnescape(copySource)
	source, found := strings.CutPrefix(strings.TrimPrefix(source, "/"), testS3Bucket+"/")
	if err != nil || !found {
		publicationHTTPError(w, 400, "InvalidArgument")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects[key] != nil {
		publicationHTTPError(w, 412, "PreconditionFailed")
		return
	}
	raw := s.objects[source]
	if raw == nil {
		publicationHTTPError(w, 404, "NoSuchKey")
		return
	}
	s.objects[key] = bytes.Clone(raw)
	s.puts = append(s.puts, key)
	_, _ = fmt.Fprint(w, "<CopyObjectResult><ETag>")
	_ = xml.EscapeText(w, []byte(s.etag(key, raw)))
	_, _ = fmt.Fprint(w, "</ETag>")
	if s.md5ETags {
		digest := sha256.Sum256(raw)
		_, _ = fmt.Fprintf(w, "<ChecksumSHA256>%s</ChecksumSHA256>", base64.StdEncoding.EncodeToString(digest[:]))
	}
	_, _ = fmt.Fprint(w, "</CopyObjectResult>")
}

func publicationHTTPError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
}

func (s *publicationS3) setFault(f func(http.ResponseWriter, *http.Request, string, bool) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

func (s *publicationS3) putCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.puts)
}

func TestS3BlockPublicationBoundaries(t *testing.T) {
	t.Parallel()
	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	manifest := readBatchFixture(t, inventory)
	local := openTestReader(t, inventory, ReaderOptions{})
	req := prom.SelectRequest{Tenant: manifest.Tenant, Start: manifest.SourceBounds.MinTime, End: manifest.SourceBounds.MaxTime}
	want, err := local.Select(t.Context(), req)
	if err != nil || len(want) == 0 {
		t.Fatalf("local rows: %d, %v", len(want), err)
	}
	for _, tc := range []struct {
		name      string
		match     func(string) bool
		persisted bool
		committed bool
	}{
		{"before data", func(k string) bool { return strings.Contains(k, "/data/") }, false, false},
		{"after data", func(k string) bool { return strings.Contains(k, "/index/") }, false, false},
		{"before commit", func(k string) bool { return strings.HasPrefix(k, blockCommitRoot) }, false, false},
		{"after commit", func(k string) bool { return strings.HasPrefix(k, blockCommitRoot) }, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var store publicationS3
			cfg := store.endpoint(t)
			r := NewFloatReader(ReaderOptions{})
			t.Cleanup(func() { _ = r.Close() })
			writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg, ConcurrentPuts: 1}, r, ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			store.setFault(func(w http.ResponseWriter, _ *http.Request, key string, persisted bool) bool {
				if persisted == tc.persisted && tc.match(key) {
					publicationHTTPError(w, 403, "AccessDenied")
					return true
				}
				return false
			})
			if err := writer.publishUpload(t.Context(), inventory, manifest); err == nil {
				t.Fatal("injected boundary returned success")
			}
			switch n := store.putCount(); tc.name {
			case "before data":
				if n != 0 {
					t.Fatalf("wrote %d objects before first PUT", n)
				}
			case "after data":
				if n != 1 {
					t.Fatalf("wrote %d objects before second PUT", n)
				}
			case "before commit":
				if n != len(manifest.Parts)*3+1 {
					t.Fatalf("wrote %d objects before commit", n)
				}
			}
			check := func(committed bool) {
				t.Helper()
				cfg.CachePath, cfg.CacheBytes = t.TempDir(), 2<<20
				remote, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
				if err != nil {
					t.Fatal(err)
				}
				defer remote.Close()
				got, err := remote.Select(t.Context(), req)
				if err != nil || !committed && len(got) != 0 || committed && !equalRawTestRows(rawTestRows(got), rawTestRows(want)) {
					t.Fatalf("committed %v, got %d rows: %v", committed, len(got), err)
				}
			}
			check(tc.committed)
			store.setFault(nil)
			if err := writer.publishUpload(t.Context(), inventory, manifest); err != nil {
				t.Fatal(err)
			}
			check(true)
			total := store.putCount()
			key := writer.uploadKey(manifest.Tenant, manifest.Block)
			if store.puts[total-1] != key || total != len(manifest.Parts)*3+2 {
				t.Fatalf("expected commit last and one PUT per distinct object, got %d", total)
			}
			if err := writer.publishUpload(t.Context(), inventory, manifest); err != nil || store.putCount() != total {
				t.Fatalf("retry changed committed inventory or objects: %v", err)
			}
		})
	}
}

func TestS3SealPublicationAndRefresh(t *testing.T) {
	var store publicationS3
	cfg := store.endpoint(t)
	cfg.RefreshInterval = 5 * time.Millisecond
	reg := prometheus.NewPedanticRegistry()
	var err error
	cfg.Metrics, err = prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	r := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = r.Close() })
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg}, r, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	remote, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	version := remote.CacheVersion(testTenant, 0)
	owner := v2part.PartID{1}
	req := prom.SelectRequest{Tenant: testTenant, Start: 100, End: 125}
	for sequence := uint64(1); sequence <= 3; sequence++ {
		metric, start := "live", int64(120)
		if sequence == 3 {
			metric, start = "later", 150
		}
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: string(prom.AppendValidatedName(nil, testTenant, metric, nil)), Data: []points.Point{
				{Timestamp: start, Value: float64(sequence)},
				{Timestamp: start + int64(sequence), Value: float64(sequence)},
			}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(t.TempDir(), "seal")
		seal, err := PublishFloatSeal(t.Context(), dir, owner, sequence, sequence, r.WithFloatSealLabelBounds(head), true)
		if err != nil {
			t.Fatal(err)
		}
		r.InstallFloatSeal(seal, 0)
		if err := writer.PublishSeal(t.Context(), dir, owner, sequence, sequence); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		m, _, err := readFloatSealManifest(root, owner, sequence, sequence, floatIntakeStream)
		if err := errors.Join(err, root.Close()); err != nil {
			t.Fatal(err)
		}
		if len(m.Membership) != 1 {
			t.Fatalf("expected a membership sidecar, got %v", m.Membership)
		}
		sealKey := writer.sealKey(owner, sequence)
		for _, ref := range m.Membership {
			key := s3ObjectKey(sealKey, "membership", ref.SHA256)
			store.mu.Lock()
			data := store.objects[key]
			membershipAt, commitAt := slices.Index(store.puts, key), slices.Index(store.puts, sealKey)
			store.mu.Unlock()
			if uint64(len(data)) != ref.Bytes || sha256.Sum256(data) != ref.SHA256 || membershipAt < 0 || membershipAt >= commitAt {
				t.Fatalf("membership payload was not published before the seal commit: payload=%d, commit=%d", membershipAt, commitAt)
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	want, err := r.Select(ctx, req)
	if err != nil || len(want) != 1 || len(want[0].Samples) != 3 {
		t.Fatalf("local seal rows: %+v: %v", want, err)
	}
	for {
		got, err := remote.Select(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(got, want) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("S3 refresh did not observe both seals: %+v", got)
		case <-tick.C:
		}
	}
	if remote.CacheVersion(testTenant, 0) == version {
		t.Fatal("committed seals did not invalidate the cache version")
	}

	fresh, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	gap := prom.SelectRequest{Tenant: testTenant, Start: 130, End: 140, Label: "__name__"}
	for _, test := range []struct {
		name   string
		reader *Reader
		labels []string
	}{
		{"writable head", r, []string{"later", "live"}},
		{"published seals", fresh, []string{"later"}},
	} {
		names, err := test.reader.DiscoverLabels(t.Context(), gap, prom.QueryLimits{})
		if err != nil || !slices.Equal(names, test.labels) {
			t.Fatalf("%s labels: got %v, want %v, err=%v", test.name, names, test.labels, err)
		}
		rows, err := test.reader.Select(t.Context(), gap)
		if err != nil || len(rows) != 0 {
			t.Fatalf("%s sample bounds: %v, %v", test.name, rows, err)
		}
	}
	response := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	got := response.Body.String()
	for _, metric := range []string{
		`prom_s3_operation_attempts_total{method="get",operation="seal_upload",outcome="not_found"} 3`,
		`prom_s3_operation_attempts_total{method="put",operation="seal_upload",outcome="success"} `,
		`prom_s3_operation_attempts_total{method="list",operation="refresh",outcome="success"} `,
		`prom_s3_operation_attempts_total{method="get",operation="reader",outcome="success"} `,
		`prom_s3_operation_failures_total{operation="seal_upload",outcome="error"} 0`,
		`prom_s3_operation_last_success_timestamp_seconds{operation="seal_upload"} `,
		`prom_s3_operation_last_success_timestamp_seconds{operation="refresh"} `,
		`prom_s3_operation_last_success_timestamp_seconds{operation="reader"} `,
	} {
		if !strings.Contains(got, metric) {
			t.Errorf("missing %s in exposition", metric)
		}
	}

}

func TestS3BlockPublicationTimeout(t *testing.T) {
	t.Parallel()
	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	manifest := readBatchFixture(t, inventory)
	var store publicationS3
	cfg := store.endpoint(t)
	r := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = r.Close() })
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg}, r, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	store.setFault(func(_ http.ResponseWriter, r *http.Request, _ string, persisted bool) bool {
		if persisted {
			return false
		}
		<-r.Context().Done()
		return true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	if err := writer.publishUpload(ctx, inventory, manifest); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
	if store.putCount() != 0 {
		t.Fatal("expired publication left a commit")
	}
	store.setFault(nil)
	if err := writer.publishUpload(t.Context(), inventory, manifest); err != nil {
		t.Fatal(err)
	}
}

func TestS3BlockPublicationSharedSlots(t *testing.T) {
	var store publicationS3
	cfg := store.endpoint(t)
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = reader.Close() })
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg, ConcurrentPuts: 2}, reader, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	release := make(chan struct{})
	entered := make(chan string, 2)
	store.setFault(func(_ http.ResponseWriter, r *http.Request, key string, persisted bool) bool {
		if !persisted {
			entered <- key
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		return false
	})
	defer close(release)
	write := func(ctx context.Context, key string) error {
		raw := []byte(key)
		return writer.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), sha256.Sum256(raw))
	}
	done := make(chan error, 2)
	for _, key := range []string{"seal/data/one", "upload/data/two"} {
		go func() { done <- write(ctx, key) }()
	}
	for range 2 {
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("PUT exited before barrier: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	admit, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stop()
	if err := write(admit, "seal/data/three"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected result on saturated PUT slots: %v", err)
	}
	if len(entered) != 0 || store.putCount() != 0 {
		t.Fatal("an extra PUT reached the endpoint while both slots were held")
	}
}

// spec: Prometheus S3 publication reads back 0 bodies when a matching full-object checksum receipt is available.
func TestPerfS3WriterChecksumReceipts(t *testing.T) {
	payload := []byte("verified payload")
	pin := sha256.Sum256(payload)
	checksum := base64.StdEncoding.EncodeToString(pin[:])
	for _, tc := range []struct {
		name      string
		put, head string
		conflict  bool
		composite bool
		shortHead bool
		wantGets  int
		wantErr   bool
	}{
		{name: "put receipt", put: checksum},
		{name: "conflict receipt", head: checksum, conflict: true},
		{name: "missing put and head receipts", wantGets: 1},
		{name: "missing put receipt", head: checksum},
		{name: "missing conflict receipt", conflict: true, wantGets: 1},
		{name: "composite receipt", head: checksum, conflict: true, composite: true, wantGets: 1},
		{name: "wrong object length", head: checksum, conflict: true, shortHead: true, wantErr: true},
		{name: "wrong put receipt", put: "wrong", wantErr: true},
		{name: "wrong conflict receipt", head: "wrong", conflict: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodPut:
					raw, err := io.ReadAll(r.Body)
					if err != nil || !bytes.Equal(raw, payload) || r.Header.Get("X-Amz-Checksum-Sha256") != checksum ||
						r.Header.Get("If-None-Match") != "*" {
						publicationHTTPError(w, 400, "BadDigest")
						return
					}
					if tc.conflict {
						publicationHTTPError(w, 412, "PreconditionFailed")
						return
					}
					w.Header().Set("X-Amz-Checksum-Sha256", tc.put)
				case http.MethodHead:
					if r.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
						publicationHTTPError(w, 400, "InvalidArgument")
						return
					}
					w.Header().Set("X-Amz-Checksum-Sha256", tc.head)
					if tc.composite {
						w.Header().Set("X-Amz-Checksum-Type", "COMPOSITE")
					}
					body := payload
					if tc.shortHead {
						body = body[:len(body)-1]
					}
					http.ServeContent(w, r, "object", time.Time{}, bytes.NewReader(body))
				case http.MethodGet:
					gets.Add(1)
					http.ServeContent(w, r, "object", time.Time{}, bytes.NewReader(payload))
				default:
					t.Errorf("unexpected method %s", r.Method)
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			defer server.Close()
			reader := NewFloatReader(ReaderOptions{})
			defer reader.Close()
			cfg := S3BlockUploadConfig{
				Read: S3ReadConfig{Bucket: "test", BlockUploadsPrefix: "upload", Client: s3store.Config{
					Region: "us-east-1", Endpoint: server.URL, PathStyle: true, HTTPClient: server.Client(),
					Credentials: credentials.NewStaticCredentialsProvider("upload", "fixture", ""),
				}},
				VerifyWriterChecksums: true,
			}
			p, err := OpenS3BlockPublisher(cfg, reader, ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			err = p.put(t.Context(), "object", bytes.NewReader(payload), int64(len(payload)), pin)
			if tc.wantErr && !errors.Is(err, ErrS3Corrupt) || !tc.wantErr && err != nil {
				t.Fatalf("put returned %v, want corrupt=%t", err, tc.wantErr)
			}
			if got := int(gets.Load()); got != tc.wantGets {
				t.Fatalf("got %d body reads, want %d", got, tc.wantGets)
			}
		})
	}
}
