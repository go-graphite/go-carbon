package storeinspect

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/golang-jwt/jwt/v5"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func catalog(t *testing.T, name string, id uint64) []byte {
	t.Helper()
	v, e := json.Marshal(chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{Name: name, Retentions: []chunkstore.Retention{{Step: 60, Count: 60}}, AggregationMethod: chunkstore.Average}, ID: id, Generation: 1})
	must(t, e)
	return v
}
func TestScanOpenStoreAndDeletes(t *testing.T) {
	dir := t.TempDir()
	db, e := pebble.Open(dir, &pebble.Options{DisableAutomaticCompactions: true})
	must(t, e)
	defer db.Close()
	for i, n := range []string{"a", "b", "c", "d"} {
		must(t, db.Set([]byte("m/"+n), catalog(t, n, uint64(i+1)), pebble.Sync))
	}
	must(t, db.Flush())
	must(t, db.Delete([]byte("m/b"), pebble.Sync))
	must(t, db.DeleteRange([]byte("m/c"), []byte("m/e"), pebble.Sync))
	must(t, db.Flush())
	// A later point SET supersedes the older range tombstone across SSTs.
	must(t, db.Set([]byte("m/d"), catalog(t, "d", 9), pebble.Sync))
	must(t, db.Flush())
	before, e := os.ReadDir(dir)
	must(t, e)
	var out bytes.Buffer
	must(t, scanMain(context.Background(), "names", []string{"-store", dir, "-sample-mod", "1", "-read-mib-s", "0"}, &out))
	dec := json.NewDecoder(&out)
	live := []string{}
	var report summary
	for {
		var raw json.RawMessage
		if e := dec.Decode(&raw); e == io.EOF {
			break
		} else {
			must(t, e)
		}
		var header struct {
			Type string `json:"type"`
		}
		must(t, json.Unmarshal(raw, &header))
		if header.Type == "name" {
			var r nameRecord
			must(t, json.Unmarshal(raw, &r))
			if r.Kind == 1 {
				live = append(live, r.Name)
			}
		} else {
			must(t, json.Unmarshal(raw, &report))
		}
	}
	if !reflect.DeepEqual(live, []string{"a", "d"}) || report.SampleLive != 2 || report.SampleDeleted != 2 || report.CatalogRangeDeletes == 0 {
		t.Fatalf("live=%v report=%+v", live, report)
	}
	after, e := os.ReadDir(dir)
	must(t, e)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("scanner changed store directory")
	}
}
func TestBinsConserveBytes(t *testing.T) {
	s := &scanner{width: 10, bins: map[uint64]*bin{}}
	key := func(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{'u'}, id) }
	must(t, s.addBytes(key(5), key(24), 1000))
	if len(s.bins) != 3 || s.bins[0].U != 250 || s.bins[1].U != 500 || s.bins[2].U != 250 {
		t.Fatalf("%+v", s.bins)
	}
	must(t, s.addBytes([]byte("a"), key(24), 20))
	if s.report.OtherBytes != 20 {
		t.Fatal(s.report)
	}
	if e := s.addBytes(key(0), key(10000000), 1); e == nil {
		t.Fatal("unbounded bins")
	}
}
func TestHashAndLimits(t *testing.T) {
	if nameHash([]byte("hello")) != 0xa430d84680aabd0b {
		t.Fatal("not FNV-1a-64")
	}
	for _, args := range [][]string{{}, {"-store", "x", "-bin-width", "0"}, {"-store", "x", "-sample-mod", "0"}, {"-store", "x", "-read-mib-s", "-1"}} {
		if scanMain(context.Background(), "names", args, io.Discard) == nil {
			t.Fatal(args)
		}
	}
	dir := t.TempDir()
	must(t, os.Symlink("missing", filepath.Join(dir, "000001.sst")))
	if e := scanMain(context.Background(), "ids", []string{"-store", dir}, io.Discard); e == nil {
		t.Fatal("accepted symlink")
	}
	must(t, os.Remove(filepath.Join(dir, "000001.sst")))
	must(t, os.WriteFile(filepath.Join(dir, "000001.sst"), []byte("broken"), 0600))
	if e := scanMain(context.Background(), "ids", []string{"-store", dir}, io.Discard); e == nil {
		t.Fatal("accepted corrupt SST")
	}
}
func TestSSTHistogram(t *testing.T) {
	dir := t.TempDir()
	f, e := vfs.Default.Create(filepath.Join(dir, "000001.sst"))
	must(t, e)
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{})
	for _, id := range []uint64{5, 24} {
		key := binary.BigEndian.AppendUint64([]byte{'u'}, id)
		must(t, w.Add(sstable.InternalKey{UserKey: key, Trailer: 1<<8 | uint64(pebble.InternalKeyKindSet)}, []byte("payload")))
	}
	must(t, w.Close())
	var out bytes.Buffer
	must(t, scanMain(context.Background(), "ids", []string{"-store", dir, "-bin-width", "10", "-read-mib-s", "0"}, &out))
	var r summary
	must(t, json.Unmarshal(out.Bytes(), &r))
	out.Reset()
	must(t, scanMain(context.Background(), "ids", []string{"-store", dir, "-bin-width", "10", "-read-mib-s", "0", "-format", "table"}, &out))
	if !strings.Contains(out.String(), "| ID from | Catalog SET records | u GiB | t GiB | KB/SET | >10x median |") {
		t.Fatalf("missing ids table: %s", out.String())
	}

	total := float64(r.OtherBytes)
	for _, b := range r.Bins {
		total += b.U + b.T
	}
	if total != float64(r.SSTBytes) || len(r.Bins) != 3 {
		t.Fatal(out.String())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if scanMain(ctx, "names", []string{"-store", dir}, io.Discard) == nil {
		t.Fatal("ignored cancellation")
	}
}
func TestBytesUsesStoreDecoder(t *testing.T) {
	dbDir := t.TempDir()
	db, e := chunkstore.Open(dbDir, chunkstore.Options{ExactBlocks: true, CacheSize: 1 << 20, SyncInterval: time.Hour})
	must(t, e)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().Unix() / 60 * 60
	_, e = db.Create(ctx, chunkstore.MetricConfig{Name: "fixture.a", Retentions: []chunkstore.Retention{{Step: 60, Count: 60}}, AggregationMethod: chunkstore.Average})
	must(t, e)
	must(t, db.UpdateMany(ctx, "fixture.a", []chunkstore.Point{{Timestamp: now - 120, Value: 1}, {Timestamp: now - 60, Value: 0}}))
	must(t, db.Flush())
	var catalogOut bytes.Buffer
	must(t, scanMain(ctx, "names", []string{"-store", dbDir, "-sample-mod", "1", "-read-mib-s", "0"}, &catalogOut))
	if !strings.Contains(catalogOut.String(), `"name":"fixture.a"`) {
		t.Fatal(catalogOut.String())
	}
	records, e := db.ExportTransfer(ctx, []string{"fixture.a"})
	must(t, e)
	expected := measureMetric(ctx, records[0])
	if expected.Error != "" || len(expected.Oldest) != 1 || expected.Oldest[0] != now-120 || expected.Newest[0] != now-60 || expected.FinitePoints[0] != 2 || expected.EncodedBytes == 0 {
		t.Fatalf("%+v", expected)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/v1/transfer/export" {
			t.Error("unexpected write path")
			w.WriteHeader(500)
			return
		}
		tok, e := jwt.Parse(r.Header.Get("X-Buckyd-Authorization"), func(*jwt.Token) (any, error) { return []byte("fixture-secret"), nil })
		if e != nil || !tok.Valid {
			t.Error("bad read token")
		}
		// Use the real transfer encoder to exercise framing and byte budgets.
		if err := chunkstore.WriteTransfer(w, records); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	token, e := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"exp": time.Now().Add(time.Minute).Unix(), "ops": []string{"read"}, "namespaces": []string{"*"}}).SignedString([]byte("fixture-secret"))
	must(t, e)
	actual := probeName(ctx, srv.Client(), srv.URL, token, "fixture.a")
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("actual=%+v expected=%+v", actual, expected)
	}
}
func TestSampleDeterministic(t *testing.T) {
	names := []string{"alpha", "beta", "gamma", "delta"}
	var a, b []string
	for _, n := range names {
		if nameHash([]byte(n))%3 == 0 {
			a = append(a, n)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	for _, n := range names {
		if nameHash([]byte(n))%3 == 0 {
			b = append(b, n)
		}
	}
	sort.Strings(a)
	sort.Strings(b)
	if strings.Join(a, ",") != strings.Join(b, ",") {
		t.Fatal(a, b)
	}
}
