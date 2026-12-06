package buckyd

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

type scanFixture struct {
	t       *testing.T
	service *Service
	db      *chunkstore.Store
	jwt     string
}

func newScanFixture(t *testing.T) *scanFixture {
	t.Helper()
	service, db := testService(t)
	service.secret = []byte("scan-secret")
	return &scanFixture{t: t, service: service, db: db, jwt: token(t, service.secret, []string{"*"}, []string{"*"})}
}

// write uses retentions whose 10 s archive covers [9880, 10000) at clock 10000.
func (f *scanFixture) write(name string, points ...chunkstore.Point) {
	f.t.Helper()
	ctx := context.Background()
	if _, err := f.db.Metadata(ctx, name); err != nil {
		if _, err := f.db.Create(ctx, chunkstore.MetricConfig{Name: name, Retentions: []chunkstore.Retention{{Step: 10, Count: 12}, {Step: 60, Count: 100}}, AggregationMethod: chunkstore.Average}); err != nil {
			f.t.Fatal(err)
		}
	}
	if len(points) > 0 {
		if err := f.db.UpdateMany(ctx, name, points); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f *scanFixture) post(body any, gz bool) *httptest.ResponseRecorder {
	f.t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		f.t.Fatal(err)
	}
	if gz {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(data)
		_ = zw.Close()
		data = buf.Bytes()
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/transfer/scan-digest", bytes.NewReader(data))
	req.Header.Set(authHeader, f.jwt)
	if gz {
		req.Header.Set("Content-Encoding", "gzip")
	}
	response := httptest.NewRecorder()
	f.service.Handler().ServeHTTP(response, req)
	return response
}

type scanReply struct {
	buckets []ScanDigestBucket
	names   []ScanDigestName
	trailer ScanDigestTrailer
}

func (f *scanFixture) scan(request ScanDigestRequest) scanReply {
	f.t.Helper()
	response := f.post(request, true)
	if response.Code != 200 || response.Header().Get("Content-Type") != "application/x-ndjson" {
		f.t.Fatalf("scan %d %s", response.Code, response.Body.String())
	}
	var out scanReply
	lines := bufio.NewScanner(response.Body)
	ended := false
	for lines.Scan() {
		if ended {
			f.t.Fatal("line after trailer")
		}
		line := lines.Bytes()
		switch {
		case bytes.HasPrefix(line, []byte(`{"B":`)):
			var b ScanDigestBucket
			_ = json.Unmarshal(line, &b)
			out.buckets = append(out.buckets, b)
		case bytes.HasPrefix(line, []byte(`{"Name":`)):
			var n ScanDigestName
			_ = json.Unmarshal(line, &n)
			out.names = append(out.names, n)
		case bytes.HasPrefix(line, []byte(`{"End":true`)):
			_ = json.Unmarshal(line, &out.trailer)
			ended = true
		default:
			f.t.Fatalf("unexpected line %s", line)
		}
	}
	if !ended || out.trailer.Error != "" {
		f.t.Fatalf("incomplete scan %+v", out.trailer)
	}
	return out
}

func scanNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("scan.m%04d", i)
	}
	return names
}

func TestScanDigestValidation(t *testing.T) {
	f := newScanFixture(t)
	f.write("a")
	ok := ScanDigestRequest{Mode: ScanDigestMode, Names: []string{"a", "b"}, From: 9890, Until: 9950}
	big := make([]string, chunkstore.MaxScanNames+1)
	for i := range big {
		big[i] = fmt.Sprintf("n%06d", i)
	}
	for name, mutate := range map[string]func(*ScanDigestRequest){
		"mode":         func(r *ScanDigestRequest) { r.Mode = "sum-v1" },
		"unsorted":     func(r *ScanDigestRequest) { r.Names = []string{"b", "a"} },
		"duplicate":    func(r *ScanDigestRequest) { r.Names = []string{"a", "a"} },
		"empty name":   func(r *ScanDigestRequest) { r.Names = []string{"", "a"} },
		"no names":     func(r *ScanDigestRequest) { r.Names = nil },
		"too many":     func(r *ScanDigestRequest) { r.Names = big },
		"until<=from":  func(r *ScanDigestRequest) { r.Until = r.From },
		"zero from":    func(r *ScanDigestRequest) { r.From = 0 },
		"buckets<0":    func(r *ScanDigestRequest) { r.Buckets = -1 },
		"buckets>max":  func(r *ScanDigestRequest) { r.Buckets = chunkstore.MaxScanNames + 1 },
		"workers>cpu":  func(r *ScanDigestRequest) { r.Workers = scanMaxWorkers() + 1 },
		"workers<0":    func(r *ScanDigestRequest) { r.Workers = -1 },
		"budget>max":   func(r *ScanDigestRequest) { r.BudgetMs = int(scanMaxBudget.Milliseconds()) + 1 },
		"proofs (TBD)": func(r *ScanDigestRequest) { r.Proofs = true },
	} {
		request := ok
		mutate(&request)
		if response := f.post(request, true); response.Code != 400 {
			t.Errorf("%s: %d %s", name, response.Code, response.Body.String())
		}
	}
	if response := f.post(map[string]any{"Mode": ScanDigestMode, "Names": []string{"a"}, "From": 1, "Until": 2, "Extra": 1}, false); response.Code != 400 {
		t.Errorf("unknown field: %d", response.Code)
	}
	// 65,536 names fit (gzip keeps the body small); a plain JSON body works too.
	if reply := f.scan(ScanDigestRequest{Mode: ScanDigestMode, Names: big[:chunkstore.MaxScanNames], From: 9890, Until: 9950, Buckets: 512}); reply.trailer.Names != chunkstore.MaxScanNames || reply.trailer.Absent != chunkstore.MaxScanNames || len(reply.buckets) != 512 {
		t.Fatalf("max names %+v", reply.trailer)
	}
	if response := f.post(ok, false); response.Code != 200 {
		t.Fatalf("plain body %d %s", response.Code, response.Body.String())
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/transfer/scan-digest", strings.NewReader("not gzip"))
	req.Header.Set(authHeader, f.jwt)
	req.Header.Set("Content-Encoding", "gzip")
	response := httptest.NewRecorder()
	f.service.Handler().ServeHTTP(response, req)
	if response.Code != 400 {
		t.Fatalf("bad gzip %d", response.Code)
	}
}

func TestScanDigestBucketsNamesAndUnion(t *testing.T) {
	points := []chunkstore.Point{{Timestamp: 9890, Value: 1}, {Timestamp: 9900, Value: 2}, {Timestamp: 9910, Value: 3}, {Timestamp: 9920, Value: 4}}
	target, d1, d2 := newScanFixture(t), newScanFixture(t), newScanFixture(t)
	names := scanNames(40)
	for i, name := range names[:30] { // the last 10 names are absent everywhere
		target.write(name, points...)
		// Donor 1 holds names 0-19, donor 2 names 10-29; shared names are split by point.
		switch {
		case i < 10:
			d1.write(name, points...)
		case i < 20:
			d1.write(name, points[:2]...)
			d2.write(name, points[2:]...)
		default:
			d2.write(name, points...)
		}
	}
	request := ScanDigestRequest{Mode: ScanDigestMode, Names: names, From: 9890, Until: 9950, Buckets: 8, Seed: 99, Lane2: true}
	full := target.scan(request)
	if full.trailer != (ScanDigestTrailer{End: true, Names: 40, Absent: 10}) || len(full.buckets) != 8 {
		t.Fatalf("target %+v", full.trailer)
	}
	request.Buckets = 0
	perName := target.scan(request)
	if len(perName.names) != 40 || perName.trailer.Absent != 10 {
		t.Fatalf("per name %+v", perName.trailer)
	}
	// Buckets are the per-name sums grouped by NameHash(Seed, name) % Buckets.
	var sums [8]uint64
	var n [8]int
	for i, line := range perName.names {
		if line.Name != names[i] || line.Found != (i < 30) || line.Found && (line.Cnt != 4 || line.Step != 10) || line.Sum2 == "" {
			t.Fatalf("name line %+v", line)
		}
		if line.Found {
			var v uint64
			_, _ = fmt.Sscanf(line.Sum, "%x", &v)
			b := chunkstore.NameHash(99, line.Name) % 8
			sums[b] += v
			n[b]++
		}
	}
	for b, line := range full.buckets {
		if line.B != b || line.N != n[b] || line.Sum != fmt.Sprintf("%016x", sums[b]) {
			t.Fatalf("bucket %d %+v, want N %d sum %016x", b, line, n[b], sums[b])
		}
	}
	// Each donor scans only the names it holds; the bucket sums add up.
	request.Buckets = 8
	request.Names = names[:20]
	r1 := d1.scan(request)
	request.Names = names[10:30]
	r2 := d2.scan(request)
	for b := range full.buckets {
		var s1, s2, s21, s22 uint64
		_, _ = fmt.Sscanf(r1.buckets[b].Sum, "%x", &s1)
		_, _ = fmt.Sscanf(r2.buckets[b].Sum, "%x", &s2)
		_, _ = fmt.Sscanf(r1.buckets[b].Sum2, "%x", &s21)
		_, _ = fmt.Sscanf(r2.buckets[b].Sum2, "%x", &s22)
		if fmt.Sprintf("%016x", s1+s2) != full.buckets[b].Sum || fmt.Sprintf("%016x", s21+s22) != full.buckets[b].Sum2 || r1.buckets[b].Cnt+r2.buckets[b].Cnt != full.buckets[b].Cnt {
			t.Fatalf("bucket %d: donors do not add up to the target", b)
		}
	}
	// A write after Until keeps every bucket clean; one inside dirties one bucket.
	request.Names = names
	target.write(names[3], chunkstore.Point{Timestamp: 9960, Value: 7})
	if got := target.scan(request); fmt.Sprint(got.buckets) != fmt.Sprint(full.buckets) {
		t.Fatal("write after Until dirtied a bucket")
	}
	target.write(names[3], chunkstore.Point{Timestamp: 9940, Value: 7})
	dirty := 0
	serial := target.scan(request)
	for b, line := range serial.buckets {
		if line != full.buckets[b] {
			dirty++
			if uint64(b) != chunkstore.NameHash(99, names[3])%8 {
				t.Fatalf("wrong dirty bucket %d", b)
			}
		}
	}
	if dirty != 1 {
		t.Fatalf("%d dirty buckets", dirty)
	}
	// Parallel runs give the same answer.
	if scanMaxWorkers() >= 2 {
		target.service.scanRunNames = 3
		request.Workers = 2
		if got := target.scan(request); fmt.Sprint(got.buckets) != fmt.Sprint(serial.buckets) || got.trailer != serial.trailer {
			t.Fatal("parallel scan differs from the serial one")
		}
	}
}

func TestScanDigestBudgetNextAndSlot(t *testing.T) {
	f := newScanFixture(t)
	names := scanNames(12)
	for _, name := range names[:9] {
		f.write(name, chunkstore.Point{Timestamp: 9900, Value: float64(len(name))})
	}
	request := ScanDigestRequest{Mode: ScanDigestMode, Names: names, From: 9890, Until: 9950, Buckets: 4}
	full := f.scan(request)
	// Runs of 2 names, 20 ms each, 30 ms budget: the cut lands between runs.
	f.service.scanRunNames = 2
	var active []int64
	f.service.scanBeforeRun = func(int) {
		active = append(active, f.service.transferActive.Load())
		time.Sleep(20 * time.Millisecond)
	}
	request.BudgetMs = 30
	var sums [4]uint64
	var counts [4]int
	rounds := 0
	for rest := names; len(rest) > 0; rounds++ {
		request.Names = rest
		part := f.scan(request)
		if part.trailer.Names == 0 || part.trailer.Names%2 != 0 && part.trailer.Names != len(rest) {
			t.Fatalf("cut inside a run %+v", part.trailer)
		}
		if part.trailer.Truncated != (part.trailer.Names < len(rest)) || part.trailer.Truncated && part.trailer.Next != rest[part.trailer.Names] {
			t.Fatalf("trailer %+v", part.trailer)
		}
		for b, line := range part.buckets {
			var v uint64
			_, _ = fmt.Sscanf(line.Sum, "%x", &v)
			sums[b] += v
			counts[b] += line.N
		}
		rest = rest[part.trailer.Names:]
	}
	if rounds < 2 {
		t.Fatal("budget never cut the request")
	}
	for b, line := range full.buckets {
		if line.N != counts[b] || line.Sum != fmt.Sprintf("%016x", sums[b]) {
			t.Fatalf("continuations do not add up in bucket %d", b)
		}
	}
	for _, n := range active {
		if n != 1 {
			t.Fatalf("scan must hold exactly one transfer slot, saw %d", n)
		}
	}
	// No free slot: 429; the capability is advertised in status.
	f.service.scanBeforeRun = nil
	for f.service.acquireTransfer() {
		defer f.service.releaseTransfer()
	}
	if response := f.post(request, true); response.Code != 429 {
		t.Fatalf("slot not taken: %d", response.Code)
	}
	status := httptest.NewRecorder()
	statusRequest := httptest.NewRequest(http.MethodGet, "/v1/transfer/status", http.NoBody)
	statusRequest.Header.Set(authHeader, f.jwt)
	f.service.Handler().ServeHTTP(status, statusRequest)
	var caps struct {
		ScanDigest         []string
		ScanDigestMaxNames int
		ScanDigestWorkers  int
	}
	if err := json.Unmarshal(status.Body.Bytes(), &caps); err != nil || !slices.Equal(caps.ScanDigest, []string{ScanDigestMode, ScanDigestStepMode}) || caps.ScanDigestMaxNames != chunkstore.MaxScanNames || caps.ScanDigestWorkers != scanMaxWorkers() {
		t.Fatalf("status %+v %v", caps, err)
	}
}

func TestScanDigestStepBindsFinitePoints(t *testing.T) {
	fine, coarse := newScanFixture(t), newScanFixture(t)
	const name = "metric"
	point := chunkstore.Point{Timestamp: 9960, Value: 7.5}
	fine.write(name, point)
	ctx := context.Background()
	if _, err := coarse.db.Create(ctx, chunkstore.MetricConfig{
		Name: name, Retentions: []chunkstore.Retention{{Step: 60, Count: 100}}, AggregationMethod: chunkstore.Average,
	}); err != nil {
		t.Fatal(err)
	}
	if err := coarse.db.UpdateMany(ctx, name, []chunkstore.Point{point}); err != nil {
		t.Fatal(err)
	}
	r := ScanDigestRequest{Mode: ScanDigestMode, Names: []string{name}, From: 9959, Until: 9961, Seed: 17, Lane2: true, Buckets: 1}
	a, b := fine.scan(r).buckets[0], coarse.scan(r).buckets[0]
	if a.Cnt != 1 || a != b {
		t.Fatalf("v1 changed for the same point: %+v / %+v", a, b)
	}
	r.Mode = ScanDigestStepMode
	a, b = fine.scan(r).buckets[0], coarse.scan(r).buckets[0]
	if a.Cnt != 1 || b.Cnt != 1 || a.Sum == b.Sum || a.Sum2 == b.Sum2 {
		t.Fatalf("v2 did not distinguish serving steps: %+v / %+v", a, b)
	}
	r.Buckets = 0
	pointReply := fine.scan(r).names[0]
	if pointReply.Step != 10 || pointReply.Cnt != a.Cnt || pointReply.Sum != a.Sum || pointReply.Sum2 != a.Sum2 {
		t.Fatalf("name and bucket disagree: %+v / %+v", pointReply, a)
	}
}
