package buckyd

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

const (
	// ScanDigestMode is the original scan digest mode.
	ScanDigestMode = "nsum-v1"
	// ScanDigestStepMode also binds each term to its serving archive step.
	ScanDigestStepMode = "nsum-v2"
	// scanRunNames caps one contiguous run (one read view) so the time
	// budget can stop a request between runs with a bounded overrun.
	scanRunNames         = 4096
	scanDefaultBudget    = 10 * time.Second
	scanMaxBudget        = time.Minute
	scanMaxDecodedBodyMB = 64
)

// ScanDigestRequest asks /v1/transfer/scan-digest for name-bound additive
// sums of the serving archive of each name over [From, Until). nsum-v2
// includes the archive step in each point term; nsum-v1 omits it.
//
// Names are sorted, unique and at most chunkstore.MaxScanNames; the body may
// be gzip (Content-Encoding: gzip). Finite points count when From <= ts < Until,
// exactly like the per-name window digest at every archive step. A coarse slot
// spanning Until counts too: later writes rolling into it may dirty a bucket.
// A frozen horizon fixes the bounds, not the contents; callers fence mutations
// and drill dirty buckets down to per-name verification.
//
// Buckets > 0 returns one NDJSON line per bucket NameHash(Seed, name) %
// Buckets; Buckets == 0 returns one line per name. Sums add up across names,
// donors and Next continuations: the target's bucket equals the sum of its
// donors' buckets when together they hold the same points. Seed changes every
// term and bucket; Lane2 adds an independent 64-bit lane (Sum2) against sum
// collisions. Workers (default 1, at most CPUs/4) read contiguous runs in
// parallel. BudgetMs bounds the request (default 10 s); a cut request ends
// with Truncated and Next, the first unread name: resend Names from Next.
// Proofs is reserved for streamed mutation fences and is rejected today.
type ScanDigestRequest struct {
	Mode     string
	Names    []string
	From     int64
	Until    int64
	Buckets  int    `json:",omitempty"`
	Seed     uint64 `json:",omitempty"`
	Workers  int    `json:",omitempty"`
	BudgetMs int    `json:",omitempty"`
	Lane2    bool   `json:",omitempty"`
	Proofs   bool   `json:",omitempty"`
}

// ScanDigestBucket is one bucket: N found names, Cnt finite points and the
// 64-bit sums in hex. Every bucket 0..Buckets-1 is sent, empty ones too.
type ScanDigestBucket struct {
	B    int
	N    int
	Sum  string
	Sum2 string `json:",omitempty"`
	Cnt  uint64
}

// ScanDigestName is one name (Buckets == 0), in request order. Step is the
// serving archive; it is zero when the window lies outside retention.
type ScanDigestName struct {
	Name  string
	Found bool
	Sum   string
	Sum2  string `json:",omitempty"`
	Cnt   uint64
	Step  int `json:",omitempty"`
}

// ScanDigestTrailer is always the last line. Names counts names read, Absent
// those the store does not hold. A response without a trailer, or with
// Error, is incomplete and must be discarded.
type ScanDigestTrailer struct {
	End       bool
	Names     int
	Absent    int
	Next      string `json:",omitempty"`
	Truncated bool
	Error     string `json:",omitempty"`
}

func scanMaxWorkers() int { return max(1, runtime.GOMAXPROCS(0)/4) }

func (r *ScanDigestRequest) validate() error {
	if r.Mode != ScanDigestMode && r.Mode != ScanDigestStepMode {
		return fmt.Errorf("scan digest mode must be %s or %s", ScanDigestMode, ScanDigestStepMode)
	}
	if r.Proofs {
		return errors.New("scan digest proofs are not supported yet")
	}
	if len(r.Names) == 0 || len(r.Names) > chunkstore.MaxScanNames {
		return fmt.Errorf("scan digest needs 1..%d names", chunkstore.MaxScanNames)
	}
	if r.From <= 0 || r.Until <= r.From || r.Until > math.MaxInt32 {
		return errors.New("scan digest window needs 0 < From < Until (Unix seconds)")
	}
	if r.BudgetMs < 0 || time.Duration(r.BudgetMs)*time.Millisecond > scanMaxBudget {
		return fmt.Errorf("scan digest budget needs 0..%d ms", scanMaxBudget.Milliseconds())
	}
	if r.Names[0] == "" {
		return errors.New("empty scan digest name")
	}
	for i := 1; i < len(r.Names); i++ {
		if r.Names[i] <= r.Names[i-1] {
			return fmt.Errorf("scan digest names must be sorted and unique at %q", r.Names[i])
		}
	}
	return nil
}

func (s *Service) decodeScanDigest(r *http.Request) (ScanDigestRequest, error) {
	var request ScanDigestRequest
	body := io.Reader(r.Body)
	var decoded *io.LimitedReader
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return request, err
		}
		defer zr.Close()
		// The compressed body is bounded by MaxBodyBytes; bound the names too.
		decoded = &io.LimitedReader{R: zr, N: max(s.config.MaxBodyBytes, scanMaxDecodedBodyMB<<20) + 1}
		body = decoded
	}
	tooLarge := func(err error) error {
		if decoded != nil && decoded.N == 0 {
			return chunkstore.ErrTransferLimit
		}
		return err
	}
	d := json.NewDecoder(body)
	d.DisallowUnknownFields()
	if err := d.Decode(&request); err != nil {
		return request, tooLarge(err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return request, tooLarge(errors.New("trailing JSON data"))
	}
	return request, request.validate()
}

type scanRun struct {
	lo, hi int
	sums   []chunkstore.NamedSum
	err    error
	done   chan struct{}
}

// scanDigest serves /v1/transfer/scan-digest. The caller holds one transfer
// slot. Runs are launched in name order and written in that order, and the
// budget only stops new runs, so the names read are always a prefix and Next
// is a clean continuation point.
func (s *Service) scanDigest(w http.ResponseWriter, r *http.Request) {
	request, err := s.decodeScanDigest(r)
	if err != nil {
		writeError(w, err, bodyErrorStatus(err))
		return
	}
	budget := scanDefaultBudget
	if request.BudgetMs > 0 {
		budget = time.Duration(request.BudgetMs) * time.Millisecond
	}
	workers := request.Workers
	if workers == 0 {
		workers = 1
	}
	maxWorkers := scanMaxWorkers()
	if workers < 1 || workers > maxWorkers {
		writeError(w, fmt.Errorf("scan digest needs 1..%d workers (CPUs/4)", maxWorkers), http.StatusBadRequest)
		return
	}
	bucketCount := request.Buckets
	if bucketCount < 0 || bucketCount > chunkstore.MaxScanNames {
		writeError(w, fmt.Errorf("scan digest needs 0..%d buckets", chunkstore.MaxScanNames), http.StatusBadRequest)
		return
	}
	deadline := time.Now().Add(budget)
	names := request.Names
	runSize := scanRunNames
	if s.scanRunNames > 0 {
		runSize = s.scanRunNames
	}
	runSize = max(1, min(runSize, (len(names)+workers-1)/workers))

	digest := s.store.NamedSumBatch
	if request.Mode == ScanDigestStepMode {
		digest = s.store.NamedStepSumBatch
	}
	ctx, cancel := context.WithCancel(r.Context())
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	runs := make(chan *scanRun, workers)
	slots := make(chan struct{}, workers)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(runs)
		for lo := 0; lo < len(names); lo += runSize {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			// The first run always starts, so every request makes progress.
			if lo > 0 && !time.Now().Before(deadline) {
				return
			}
			run := &scanRun{lo: lo, hi: min(lo+runSize, len(names)), done: make(chan struct{})}
			select {
			case runs <- run:
			case <-ctx.Done():
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots; close(run.done) }()
				if s.scanBeforeRun != nil {
					s.scanBeforeRun(run.lo)
				}
				run.sums = make([]chunkstore.NamedSum, run.hi-run.lo)
				run.err = digest(ctx, names[run.lo:run.hi], int(request.From), int(request.Until), request.Seed, request.Lane2, func(i int, sum chunkstore.NamedSum) error {
					run.sums[i] = sum
					return nil
				})
			}()
		}
	}()

	var out *bufio.Writer
	encode := func(value any) error {
		if out == nil {
			w.Header().Set("Content-Type", "application/x-ndjson")
			out = bufio.NewWriterSize(w, 64<<10)
		}
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		_, _ = out.Write(data)
		return out.WriteByte('\n')
	}
	flush := func() {
		if out != nil && out.Flush() == nil {
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
	}
	var buckets []chunkstore.PointSum
	var lane2 []uint64
	var found []int
	if bucketCount > 0 {
		buckets, found = make([]chunkstore.PointSum, bucketCount), make([]int, bucketCount)
		if request.Lane2 {
			lane2 = make([]uint64, bucketCount)
		}
	}
	trailer := ScanDigestTrailer{End: true}
	hex := func(v uint64) string { return fmt.Sprintf("%016x", v) }
	for run := range runs {
		<-run.done
		if run.err == nil {
			run.err = ctx.Err()
		}
		if run.err != nil {
			if out == nil {
				code := 500
				if errors.Is(run.err, chunkstore.ErrTransferLimit) {
					code = 413
				}
				writeError(w, run.err, code)
				return
			}
			trailer.Error = run.err.Error()
			_ = encode(trailer)
			flush()
			return
		}
		for i, sum := range run.sums {
			trailer.Names++
			if !sum.Found {
				trailer.Absent++
			}
			if bucketCount == 0 {
				line := ScanDigestName{Name: names[run.lo+i], Found: sum.Found, Sum: hex(sum.Sum), Cnt: sum.Count, Step: sum.Step}
				if request.Lane2 {
					line.Sum2 = hex(sum.Sum2)
				}
				if err := encode(line); err != nil {
					return
				}
				continue
			}
			if !sum.Found {
				continue
			}
			b := sum.Hash % uint64(bucketCount)
			found[b]++
			buckets[b].Merge(chunkstore.PointSum{Sum: sum.Sum, Count: sum.Count})
			if lane2 != nil {
				lane2[b] += sum.Sum2
			}
		}
		if bucketCount == 0 {
			flush()
		}
	}
	if trailer.Names < len(names) {
		trailer.Next, trailer.Truncated = names[trailer.Names], true
	}
	for b := range buckets {
		line := ScanDigestBucket{B: b, N: found[b], Sum: hex(buckets[b].Sum), Cnt: buckets[b].Count}
		if lane2 != nil {
			line.Sum2 = hex(lane2[b])
		}
		if err := encode(line); err != nil {
			return
		}
	}
	_ = encode(trailer)
	flush()
}
