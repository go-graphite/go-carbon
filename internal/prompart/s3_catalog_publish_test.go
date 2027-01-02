package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// spec: Prometheus compact publication reads back 0 object bodies when S3 acknowledges their checksums.
func TestPerfCompactPublicationAcknowledgements(t *testing.T) {
	owner := v2part.PartID{1}
	dir := compactReceiptArchive(t, newCatalogFixture(t), owner, 1)
	requests := []prom.SelectRequest{{Tenant: testTenant, Start: 1, End: 2}, {Tenant: "missing", Start: 1, End: 2}}
	var want []catalogReply
	for _, tc := range []struct {
		name     string
		wantGETs int
		wantErr  string
	}{
		{name: "uncached"},
		{name: "cached"},
		{name: "versioned"},
		{name: "head-only checksum"},
		{name: "missing checksums", wantGETs: 1},
		{name: "missing identity", wantGETs: 1},
		{name: "composite checksum", wantGETs: 1},
		{name: "different version", wantErr: "identity changed"},
		{name: "different ETag", wantErr: "identity changed"},
		{name: "different length", wantErr: "length differs"},
		{name: "acknowledged changed body", wantErr: "checksum differs"},
		{name: "changed body without checksum", wantGETs: 1, wantErr: "published object differs"},
		{name: "restart after PUT", wantGETs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCatalogFixture(t)
			f.writer.writerChecksums = tc.name == "cached"
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			versioned := tc.name == "versioned" || tc.name == "different version"
			noChecksum := tc.name == "missing checksums" || tc.name == "changed body without checksum"
			changed := tc.name == "acknowledged changed body" || tc.name == "changed body without checksum"
			isData := func(key string) bool {
				suffix, found := strings.CutPrefix(key, s3PublicationRoot)
				_, object, _ := strings.Cut(suffix, "/")
				return found && strings.HasPrefix(object, "data/")
			}
			var restarted atomic.Bool
			var mu sync.Mutex
			var heads, gets int
			readbacks := make(map[string]int)
			f.store.md5ETags = true
			f.store.opaqueETags = make(map[string]string)
			f.store.fault = func(w http.ResponseWriter, _ *http.Request, key string, stored bool) bool {
				if !stored || !isData(key) {
					return false
				}
				if versioned {
					w.Header().Set("X-Amz-Version-Id", "original")
				}
				if tc.name == "head-only checksum" || noChecksum {
					w.Header().Del("X-Amz-Checksum-Sha256")
				}
				if tc.name == "missing identity" {
					w.Header().Del("ETag")
				}
				if changed || tc.name == "different length" {
					f.store.mu.Lock()
					bad := bytes.Clone(f.store.objects[key])
					if changed {
						bad[len(bad)-1] ^= 1
					} else {
						bad = bad[:len(bad)-1]
					}
					f.store.objects[key] = bad
					// Preserve the PUT's identity and acknowledged digest.
					// The HEAD checksum below reflects the stored bytes.
					f.store.opaqueETags[key] = w.Header().Get("ETag")
					f.store.mu.Unlock()
				}
				if tc.name == "different ETag" {
					w.Header().Set("ETag", `"old"`)
				}
				if tc.name == "restart after PUT" && restarted.CompareAndSwap(false, true) {
					cancel()
				}
				return false
			}
			f.store.read = func(w http.ResponseWriter, r *http.Request, key string, raw []byte) {
				if r.Method == http.MethodHead && r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" {
					mu.Lock()
					heads++
					mu.Unlock()
					sum := sha256.Sum256(raw)
					w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
					w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
					if isData(key) {
						switch tc.name {
						case "versioned":
							w.Header().Set("X-Amz-Version-Id", "original")
						case "different version":
							w.Header().Set("X-Amz-Version-Id", "different")
						case "composite checksum":
							w.Header().Set("X-Amz-Checksum-Type", "COMPOSITE")
						}
						if noChecksum {
							w.Header().Del("X-Amz-Checksum-Sha256")
						}
					}
				}
				if r.Method == http.MethodGet && (strings.HasPrefix(key, s3PublicationRoot) || strings.Contains(key, "/root/")) && raw != nil {
					mu.Lock()
					gets++
					readbacks[key] += len(raw)
					mu.Unlock()
				}
			}
			publish := func(ctx context.Context) error {
				return f.writer.publishCatalogGeneration(ctx, testCatalog, dir, owner, 1, 2, v2part.Digest{}, false, true, nil)
			}
			pointerAbsent := func() {
				t.Helper()
				if _, _, _, err := readCatalogPointer(t.Context(), f.writer.source, testCatalog); !errors.Is(err, ErrS3Incomplete) {
					t.Fatalf("expected no committed generation, got %v", err)
				}
			}
			err := publish(ctx)
			if tc.name == "restart after PUT" {
				if !restarted.Load() || !errors.Is(err, context.Canceled) {
					t.Fatalf("publication did not stop after the first PUT: %v", err)
				}
				pointerAbsent()
				f.writer, err = OpenS3BlockPublisher(S3BlockUploadConfig{Read: f.config}, f.local, ReaderOptions{})
				if err != nil {
					t.Fatal(err)
				}
				err = publish(t.Context())
			}
			mu.Lock()
			var bytesRead int
			for key, n := range readbacks {
				if !isData(key) {
					t.Errorf("unexpected publication body read: %s (%d bytes)", key, n)
				}
				bytesRead += n
			}
			t.Logf("publication bodies: GET=%d HEAD=%d bytes=%d result=%v", gets, heads, bytesRead, err)
			if gets != tc.wantGETs {
				t.Errorf("got %d body reads, want %d", gets, tc.wantGETs)
			}
			mu.Unlock()
			if tc.wantErr != "" {
				if !errors.Is(err, ErrS3Corrupt) || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want corruption (%s), got %v", tc.wantErr, err)
				}
				pointerAbsent()
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cfg := f.config
			cfg.CatalogPrefix, cfg.BlockUploadsPrefix = testCatalog, ""
			reader := openCatalogTestReader(t, cfg)
			if want == nil {
				want = catalogReplies(t, reader, requests)
				if len(want[0].Wire) == 0 || want[0].SelectErr != "" {
					t.Fatalf("fixture returned no successful samples: %+v", want[0])
				}
			} else {
				assertCatalogReplies(t, reader, requests, want)
			}
		})
	}
}
