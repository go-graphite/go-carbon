package prompart

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
)

func exportS3Fixture(t *testing.T, inventory string) s3Fixture {
	t.Helper()
	dest := filepath.Join(t.TempDir(), "publication")
	pin, err := ExportS3Publication(t.Context(), inventory, dest, testS3Shard)
	if err != nil {
		t.Fatal(err)
	}
	f := s3Fixture{shard: testS3Shard, pin: pin, objects: make(map[string][]byte), keys: make(map[string]string)}
	err = fs.WalkDir(os.DirFS(dest), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		f.objects[path] = mustRead(t, filepath.Join(dest, filepath.FromSlash(path)))
		for kind, name := range map[string]string{
			"manifest": manifestName, "descriptor": descriptorName, "frames": s3FrameTableName,
			"index": indexName, "data": dataName,
		} {
			if strings.Contains(path, "/"+kind+"/") && f.keys[name] == "" {
				f.keys[name] = path
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestS3FrameTableOpenAndSelectParity(t *testing.T) {
	inventory := runBatchFixture(t, frameSpanningSource(t), 1, DefaultPartBytes).Inventory
	legacy := publishS3Fixture(t, testS3Shard, inventory)
	compact := exportS3Fixture(t, inventory)
	local := openTestReader(t, inventory, ReaderOptions{})
	if compact.pin == legacy.pin {
		t.Fatal("publication pin did not change")
	}
	for name, fixture := range map[string]s3Fixture{"legacy": legacy, "table": compact} {
		t.Run(name, func(t *testing.T) {
			var fullIndex, fullData, rangedIndex, rangedData atomic.Int64
			cfg := fixture.endpoint(t, func(_ http.ResponseWriter, r *http.Request, key string, _ []byte) bool {
				ranged := r.Header.Get("Range") != ""
				switch {
				case strings.Contains(key, "/index/") && ranged:
					rangedIndex.Add(1)
				case strings.Contains(key, "/data/") && ranged:
					rangedData.Add(1)
				case strings.Contains(key, "/index/"):
					fullIndex.Add(1)
				case strings.Contains(key, "/data/"):
					fullData.Add(1)
				}
				return false
			})
			r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var expected uint64
			for key, object := range fixture.objects {
				if name == "legacy" || (!strings.Contains(key, "/index/") && !strings.Contains(key, "/data/")) {
					expected += uint64(len(object))
				}
			}
			if got := r.S3StartupBytesHashed(); got != expected {
				t.Fatalf("open read and hashed %d bytes, want %d", got, expected)
			}
			if name == "table" && (fullIndex.Load() != 0 || fullData.Load() != 0) {
				t.Fatal("table open fetched a canonical object")
			}
			req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888,
				Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}}
			checkSparseParity(t, r, local, req)
			if name == "table" && (rangedIndex.Load() == 0 || rangedData.Load() == 0 || fullIndex.Load() != 0) {
				t.Fatal("table-backed exact metric query did not use only verified ranges")
			}
			req.Matchers = append(req.Matchers, prom.Matcher{Name: "optional", Value: "", Type: "="})
			checkSparseParity(t, r, local, req)
			req.Matchers[0] = prom.Matcher{Name: prom.NameLabel, Value: "alpha|gamma", Type: "=~"}
			checkSparseParity(t, r, local, req)
			req.Matchers = nil
			checkSparseParity(t, r, local, req)
			if name == "table" && (fullIndex.Load() == 0 || fullData.Load() != 0) {
				t.Fatal("matcher fallback should verify and open the full index alone")
			}
		})
	}
}

func TestS3FrameTableRejectsCorruptObjects(t *testing.T) {
	fixture := exportS3Fixture(t, runBatchFixture(t, frameSpanningSource(t), 1, DefaultPartBytes).Inventory)
	req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}}
	for _, name := range []string{s3FrameTableName, "missing table", indexName, dataName} {
		t.Run(name, func(t *testing.T) {
			cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
				kind := name
				if name == "missing table" {
					kind = s3FrameTableName
				}
				switch kind {
				case indexName:
					if !strings.Contains(key, "/index/") {
						return false
					}
				case dataName:
					if !strings.Contains(key, "/data/") {
						return false
					}
				default:
					if key != fixture.keys[kind] {
						return false
					}
				}
				if name == "missing table" {
					http.NotFound(w, r)
					return true
				}
				bad := bytes.Clone(b)
				start := 0
				if r.Header.Get("Range") != "" {
					if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &start); err != nil {
						t.Errorf("parse range: %v", err)
						return false
					}
				}
				bad[start] ^= 0x80
				http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(bad))
				return true
			})
			cfg.QueryReadWorkers = 2
			reader, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if name == s3FrameTableName || name == "missing table" {
				want := ErrS3Corrupt
				if name == "missing table" {
					want = ErrS3Incomplete
				}
				if reader != nil || !errors.Is(err, want) {
					t.Fatalf("open returned reader=%v err=%v, want %v", reader != nil, err, want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			rows, err := reader.Select(t.Context(), req)
			if rows != nil || !errors.Is(err, ErrS3Corrupt) {
				t.Fatalf("corrupt frame returned %d rows, %v", len(rows), err)
			}
		})
	}
}

func TestExportS3RejectsUnverifiedCanonicalFile(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	parts := readBatchFixture(t, inventory).Parts
	file := filepath.Join(inventory, parts[0].name(), dataName)
	raw := mustRead(t, file)
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	dest := filepath.Join(parent, "publication")
	if pin, err := ExportS3Publication(t.Context(), inventory, dest, testS3Shard); err == nil || pin != "" {
		t.Fatalf("corrupt import produced pin %q and error %v", pin, err)
	}
	if children, err := os.ReadDir(parent); err != nil || len(children) != 0 {
		t.Fatalf("corrupt import left a partial publication: %v, %v", children, err)
	}
}

func TestExportS3CanonicalBytesUnchanged(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 2, DefaultPartBytes).Inventory
	legacy, compact := publishS3Fixture(t, testS3Shard, inventory), exportS3Fixture(t, inventory)
	var dataObjects int
	for key, want := range legacy.objects {
		if strings.Contains(key, "/index/") || strings.Contains(key, "/data/") {
			dataObjects++
			if !reflect.DeepEqual(compact.objects[key], want) {
				t.Fatalf("export rewrote canonical object %q", key)
			}
		}
	}
	if dataObjects == 0 {
		t.Fatal("fixture has no canonical objects")
	}
}
