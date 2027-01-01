package v2daemon

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/points"
)

type journalObject struct {
	data           []byte
	checksum, etag string
	modified       time.Time
	storageClass   string
}

type journalObjectTestServer struct {
	mu                  sync.Mutex
	objects             map[string]journalObject
	put                 func(http.ResponseWriter, *http.Request, func())
	checkpointPut       func(http.ResponseWriter, *http.Request, []byte, func())
	gets                []string
	lists               []string
	listHook            func(http.ResponseWriter, *http.Request) bool // Runs with mu held.
	deleteErrors        map[string]string
	deleteOmit          map[string]bool
	deleteReplace       map[string]journalObject
	ignoreDeleteETags   bool
	ignoreCopyCondition bool
	md5ETags            bool
	checksumHeadPrefix  string
	checksumHeads       []string
	deleteCalls         int
	deleteKeys          []string
	serverTime          time.Time
	versioning          string
	objectLock          bool
	lifecycle           string
	copyFrom            *journalObjectTestServer
}

// Snapshot only the object map. Fault cases clone any body they mutate.
func (s *journalObjectTestServer) snapshot() map[string]journalObject {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.objects)
}

func (s *journalObjectTestServer) setPut(put func(http.ResponseWriter, *http.Request, func())) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.put = put
}

func journalObjectError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
}

func (s *journalObjectTestServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const bucket = "/archive/"
	key := strings.TrimPrefix(r.URL.Path, bucket)
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.serverTime
	if now.IsZero() {
		now = time.Now()
	} else {
		w.Header().Set("Date", now.UTC().Format(http.TimeFormat))
	}
	if r.Method == http.MethodPost && (r.URL.Path == bucket || r.URL.Path+"/" == bucket) && r.URL.Query().Has("delete") {
		s.deleteObjects(w, r)
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Has("versioning") {
		fmt.Fprint(w, "<VersioningConfiguration>")
		if s.versioning != "" {
			fmt.Fprintf(w, "<Status>%s</Status>", s.versioning)
		}
		fmt.Fprint(w, "</VersioningConfiguration>")
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Has("object-lock") {
		if s.objectLock {
			fmt.Fprint(w, "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>")
			return
		}
		journalObjectError(w, 404, "ObjectLockConfigurationNotFoundError")
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Has("lifecycle") {
		if s.lifecycle == "" {
			journalObjectError(w, 404, "NoSuchLifecycleConfiguration")
		} else {
			fmt.Fprint(w, s.lifecycle)
		}
		return
	}
	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		query := r.URL.Query()
		prefix, after := query.Get("prefix"), query.Get("start-after")
		token := query.Get("continuation-token")
		s.lists = append(s.lists, prefix)
		if s.listHook != nil && s.listHook(w, r) {
			return
		}
		fmt.Fprint(w, "<ListBucketResult>")
		var keys []string
		delimiter := query.Get("delimiter")
		common := make(map[string]bool)
		for match := range s.objects {
			if !strings.HasPrefix(match, prefix) || match <= max(after, token) {
				continue
			}
			if delimiter != "" {
				if owner, _, found := strings.Cut(strings.TrimPrefix(match, prefix), delimiter); found {
					common[prefix+owner+delimiter] = true
					continue
				}
			}
			keys = append(keys, match)
		}
		sort.Strings(keys)
		for _, commonPrefix := range slices.Sorted(maps.Keys(common)) {
			fmt.Fprint(w, "<CommonPrefixes><Prefix>")
			_ = xml.EscapeText(w, []byte(commonPrefix))
			fmt.Fprint(w, "</Prefix></CommonPrefixes>")
		}
		maxKeys := 1000
		if requested, err := strconv.Atoi(query.Get("max-keys")); err == nil && requested >= 0 {
			maxKeys = min(maxKeys, requested)
		}
		next := ""
		if len(keys) > maxKeys {
			keys = keys[:maxKeys]
			if maxKeys > 0 {
				next = keys[maxKeys-1]
			}
		}
		fmt.Fprintf(w, "<IsTruncated>%t</IsTruncated><KeyCount>%d</KeyCount>", next != "", len(keys)+len(common))
		for _, field := range []struct{ name, value string }{{"ContinuationToken", token}, {"NextContinuationToken", next}} {
			if field.value != "" {
				fmt.Fprintf(w, "<%s>", field.name)
				_ = xml.EscapeText(w, []byte(field.value))
				fmt.Fprintf(w, "</%s>", field.name)
			}
		}
		for _, match := range keys {
			object := s.objects[match]
			fmt.Fprint(w, "<Contents><Key>")
			_ = xml.EscapeText(w, []byte(match))
			fmt.Fprintf(w, "</Key><Size>%d</Size><ETag>", len(object.data))
			_ = xml.EscapeText(w, []byte(object.etag))
			fmt.Fprint(w, "</ETag></Contents>")
		}
		fmt.Fprint(w, "</ListBucketResult>")
		return
	}
	current, exists := s.objects[key]
	switch r.Method {
	case http.MethodHead:
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(current.data)))
		if s.checksumHeadPrefix != "" && strings.HasPrefix(key, s.checksumHeadPrefix) &&
			r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" {
			w.Header().Set("X-Amz-Checksum-Sha256", current.checksum)
			w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
			s.checksumHeads = append(s.checksumHeads, key)
		}
		w.Header().Set("ETag", current.etag)
		w.Header().Set("Last-Modified", current.modified.UTC().Format(http.TimeFormat))
		if current.storageClass != "" {
			w.Header().Set("X-Amz-Storage-Class", current.storageClass)
		}
	case http.MethodDelete:
		s.deleteCalls++
		if match := r.Header.Get("If-Match"); exists && match != "" && current.etag != match {
			journalObjectError(w, 412, "PreconditionFailed")
			return
		}
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		s.gets = append(s.gets, key)
		if !exists {
			journalObjectError(w, 404, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", current.etag)
		w.Header().Set("Last-Modified", current.modified.UTC().Format(http.TimeFormat))
		if current.storageClass != "" {
			w.Header().Set("X-Amz-Storage-Class", current.storageClass)
		}
		if r.Header.Get("Range") != "" {
			http.ServeContent(w, r, key, current.modified, bytes.NewReader(current.data))
			return
		}
		w.Header().Set("X-Amz-Checksum-Sha256", current.checksum)
		_, _ = w.Write(current.data)
	case http.MethodPut:
		if match := r.Header.Get("If-Match"); match != "" && (!exists || current.etag != match) ||
			r.Header.Get("If-None-Match") == "*" && exists && (r.Header.Get("X-Amz-Copy-Source") == "" || !s.ignoreCopyCondition) {
			journalObjectError(w, 412, "PreconditionFailed")
			return
		}
		if copySource := r.Header.Get("X-Amz-Copy-Source"); copySource != "" {
			s.copyObject(w, r, key, copySource, now)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			journalObjectError(w, 400, "InvalidRequest")
			return
		}
		digest := sha256.Sum256(data)
		checksum := base64.StdEncoding.EncodeToString(digest[:])
		if checksum != r.Header.Get("X-Amz-Checksum-Sha256") {
			journalObjectError(w, 400, "BadDigest")
			return
		}
		object := journalObject{data: data, checksum: checksum, etag: "\"" + hex.EncodeToString(digest[:]) + "\"",
			modified: now, storageClass: r.Header.Get("X-Amz-Storage-Class")}
		persist := func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.md5ETags {
				object.etag = fmt.Sprintf(`"%x"`, md5.Sum(data))
			}
			s.objects[key] = object
			w.Header().Set("ETag", object.etag)
			w.Header().Set("X-Amz-Checksum-Sha256", object.checksum)
		}
		hook, checkpointHook := s.put, s.checkpointPut
		s.mu.Unlock()
		if checkpointHook != nil {
			checkpointHook(w, r, data, persist)
		} else if hook != nil && strings.Contains(key, "/request-") {
			hook(w, r, persist)
		} else {
			persist()
		}
		s.mu.Lock()
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *journalObjectTestServer) copyObject(w http.ResponseWriter, r *http.Request, key, copySource string, now time.Time) {
	source, err := url.PathUnescape(copySource)
	originKey, valid := strings.CutPrefix(source, "archive/")
	if err != nil || !valid || s.copyFrom == nil || r.Header.Get("If-None-Match") != "*" ||
		r.Header.Get("X-Amz-Checksum-Algorithm") != "SHA256" {
		journalObjectError(w, 400, "InvalidRequest")
		return
	}
	s.copyFrom.mu.Lock()
	object, exists := s.copyFrom.objects[originKey]
	s.copyFrom.mu.Unlock()
	if !exists {
		journalObjectError(w, 404, "NoSuchKey")
		return
	}
	object.storageClass = r.Header.Get("X-Amz-Storage-Class")
	object.etag = `"copy-` + strings.Trim(object.etag, `"`) + `"`
	if s.md5ETags {
		object.etag = fmt.Sprintf(`"%x"`, md5.Sum(object.data))
	}
	object.modified = now
	s.objects[key] = object
	fmt.Fprintf(w, "<CopyObjectResult><ETag>%s</ETag><ChecksumSHA256>%s</ChecksumSHA256></CopyObjectResult>", object.etag, object.checksum)
}

func journalStoreTest(t *testing.T, inProcess ...bool) (*journalObjectTestServer, PrometheusConfig) {
	t.Helper()
	objects := &journalObjectTestServer{objects: make(map[string]journalObject)}
	if len(inProcess) > 0 && inProcess[0] {
		return objects, journalStoreTestConfig(t, "http://archive.invalid", compactReclaimHTTPClient(objects))
	}
	server := httptest.NewServer(objects)
	t.Cleanup(server.Close)
	return objects, journalStoreTestConfig(t, server.URL, nil)
}

func journalStoreTestConfig(t *testing.T, endpoint string, client aws.HTTPClient) PrometheusConfig {
	t.Helper()
	config := PrometheusConfig{
		Path: t.TempDir(), SealInterval: time.Hour, RetireJournal: true,
		JournalS3: &prompart.IntakeJournalConfig{
			Bucket: "archive", Prefix: "stream", Timeout: 500 * time.Millisecond,
			Client: s3store.Config{Region: "us-east-1", Endpoint: endpoint, PathStyle: true,
				Credentials: credentials.NewStaticCredentialsProvider("access", "secret", "")},
		},
	}
	if client != nil {
		config.JournalS3.Client.HTTPClient = client
	}
	return config
}

func openJournalTestStore(t *testing.T, cfg PrometheusConfig) *PrometheusStore {
	t.Helper()
	owner, err := OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	return owner
}

func appendJournalTestPoint(t *testing.T, owner *PrometheusStore, ts int64, bits uint64) error {
	t.Helper()
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	rows := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(bits)}}}}
	rejected, err := owner.AppendPrometheus(t.Context(), "one", rows)
	return errors.Join(rejected, err)
}

func journalTestSamples(t *testing.T, owner *PrometheusStore, want ...uint64) {
	t.Helper()
	rows, err := owner.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 0, End: 10,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 && len(rows) == 0 {
		return
	}
	if len(rows) != 1 || len(rows[0].Samples) != len(want) {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	for i, sample := range rows[0].Samples {
		if got := math.Float64bits(sample.Value); got != want[i] || sample.Timestamp != int64(i+1) {
			t.Fatalf("sample %d has timestamp %d and bits %x, want %d and %x", i, sample.Timestamp, got, i+1, want[i])
		}
	}
}

func TestPrometheusS3JournalACKAndOwnership(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	owner := openJournalTestStore(t, cfg)
	other := cfg
	other.Path = t.TempDir()
	if second, err := OpenPrometheusStore(t.Context(), other); !errors.Is(err, prompart.ErrIntakeOwned) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("unexpected second owner: %v", err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	objects.setPut(func(w http.ResponseWriter, r *http.Request, persist func()) {
		persist()
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	const stale = 0x7ff0000000000002
	result := make(chan error, 1)
	go func() { result <- appendJournalTestPoint(t, owner, 1, stale) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("PUT did not start")
	}
	journalTestSamples(t, owner)
	select {
	case err := <-result:
		t.Fatalf("write finished without receipt: %v", err)
	default:
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	journalTestSamples(t, owner, stale)
	objects.setPut(nil)
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(owner.journal); err != nil || len(files) != 0 {
		t.Fatalf("G56 did not retire the local group: %v, %v", files, err)
	}
	restart := openJournalTestStore(t, cfg)
	journalTestSamples(t, restart, stale)
	if err := restart.Close(); err != nil {
		t.Fatal(err)
	}
	other.JournalS3 = new(prompart.IntakeJournalConfig)
	*other.JournalS3 = *cfg.JournalS3
	other.JournalS3.RequireExisting = true
	restored := openJournalTestStore(t, other)
	journalTestSamples(t, restored, stale)
	if err := appendJournalTestPoint(t, restored, 1, stale); err != nil {
		t.Fatal(err)
	}
	journalTestSamples(t, restored, stale)
}

func TestPrometheusS3JournalRetry(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"reject", "timeout-before-put", "timeout-after-put", "missing-put-checksum"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			objects, cfg := journalStoreTest(t)
			owner := openJournalTestStore(t, cfg)
			objects.setPut(func(w http.ResponseWriter, r *http.Request, persist func()) {
				switch mode {
				case "reject":
					journalObjectError(w, 403, "AccessDenied")
				case "timeout-before-put":
					<-r.Context().Done()
				case "timeout-after-put":
					persist()
					<-r.Context().Done()
				case "missing-put-checksum":
					persist()
					w.Header().Del("X-Amz-Checksum-Sha256")
				}
			})
			const negZero = 1 << 63
			err := appendJournalTestPoint(t, owner, 1, negZero)
			if mode == "missing-put-checksum" {
				if err != nil {
					t.Fatalf("GET should verify exact bytes when the PUT checksum is absent: %v", err)
				}
			} else {
				if !errors.Is(err, errPromJournalRetry) {
					t.Fatalf("want retryable storage error, got %v", err)
				}
				journalTestSamples(t, owner)
				if _, err := os.Stat(filepath.Join(owner.journal, promSequence("request", 1))); !os.IsNotExist(err) {
					t.Fatalf("local commit was published before receipt: %v", err)
				}
			}
			objects.setPut(nil)
			if err := appendJournalTestPoint(t, owner, 1, negZero); err != nil {
				t.Fatal(err)
			}
			journalTestSamples(t, owner, negZero)
			if err := appendJournalTestPoint(t, owner, 2, 0x7ff800000000003a); err != nil {
				t.Fatal(err)
			}
			journalTestSamples(t, owner, negZero, 0x7ff800000000003a)
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.Path = t.TempDir()
			journalTestSamples(t, openJournalTestStore(t, cfg), negZero, 0x7ff800000000003a)
		})
	}
}

func TestPrometheusS3JournalRejectsMissingPrefix(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	owner := openJournalTestStore(t, cfg)
	for ts := int64(1); ts <= 2; ts++ {
		if err := appendJournalTestPoint(t, owner, ts, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	objects.mu.Lock()
	delete(objects.objects, "prom-journal-v1/stream/"+promSequence("request", 1))
	objects.mu.Unlock()

	cfg.Path = t.TempDir()
	other, err := OpenPrometheusStore(t.Context(), cfg)
	if other != nil {
		_ = other.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "before end of stream") {
		t.Fatalf("unexpected response to missing journal group: %v", err)
	}
}
