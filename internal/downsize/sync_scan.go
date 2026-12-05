package downsize

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Streaming bucket digests (buckyd /v1/transfer/scan-digest, mode nsum-v1)
// verify a run of up to 65,536 names with one request per store and window.
// The sums are name-bound and additive: when the donors together hold exactly
// the target's points of a name over [From, Until), the donors' bucket sums add
// up to the target's. Clean buckets skip the per-name digest/point path; names
// of dirty buckets drill down to per-name sums and then to checkWindow, which
// decides holes and repair exactly as before. Fences are unchanged: every
// batch's mutation proofs are read before its run is scanned and again after
// the batch, so a write between the two never reaches the frontier.
const (
	syncScanMode = "nsum-v1"
	// Receipt version: the preview implementation omitted slots spanning Until.
	syncScanSlotRule       = "timestamp-v1"
	syncScanMaxNames       = 65536
	syncScanNamesPerBucket = 128
	syncScanDirtyFallback  = 0.10 // dirty bucket fraction that switches the next run to per-name sums
)

type syncScanRequest struct {
	Mode     string
	Names    []string
	From     int64
	Until    int64
	Buckets  int    `json:",omitempty"`
	Seed     uint64 `json:",omitempty"`
	Workers  int    `json:",omitempty"`
	BudgetMs int    `json:",omitempty"`
	Lane2    bool   `json:",omitempty"`
}

type syncScanSum struct {
	N, Found  int
	Sum, Sum2 uint64
	Cnt       uint64
}

func (a *syncScanSum) add(b syncScanSum) {
	a.N += b.N
	a.Sum += b.Sum
	a.Sum2 += b.Sum2
	a.Cnt += b.Cnt
}

// syncScanReply holds bucket sums (Buckets > 0) or per-name sums. Names a
// store does not hold are absent from Names. Calls counts HTTP requests,
// continuations included.
type syncScanReply struct {
	Buckets []syncScanSum
	Names   map[string]syncScanSum
	Calls   int
}

// syncScanBackend is optional: stores that do not advertise nsum-v1 keep the
// per-name digest path.
type syncScanBackend interface {
	ScanCapable(ctx context.Context, store string) (bool, error)
	ScanDigest(ctx context.Context, store string, r syncScanRequest) (syncScanReply, error)
}

type syncScanWire struct {
	B         *int
	N         int
	Name      string
	Found     bool
	Sum, Sum2 string
	Cnt       uint64
	End       bool
	Next      string
	Truncated bool
	Error     string
}

func parseScanHex(v string) (uint64, error) {
	if v == "" {
		return 0, nil
	}
	return strconv.ParseUint(v, 16, 64)
}

// decodeScanDigest folds one NDJSON response into reply. It returns the
// continuation name, or "" when the request is complete.
func decodeScanDigest(data []byte, buckets int, reply *syncScanReply) (string, error) {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64<<10), 8<<20)
	for sc.Scan() {
		var w syncScanWire
		if err := json.Unmarshal(sc.Bytes(), &w); err != nil {
			return "", fmt.Errorf("scan digest line: %w", err)
		}
		if w.End {
			if w.Error != "" {
				return "", fmt.Errorf("scan digest: %s", w.Error)
			}
			if w.Truncated {
				if w.Next == "" {
					return "", errors.New("scan digest: truncated without Next")
				}
				return w.Next, nil
			}
			return "", nil
		}
		sum, err := parseScanHex(w.Sum)
		if err != nil {
			return "", err
		}
		sum2, err := parseScanHex(w.Sum2)
		if err != nil {
			return "", err
		}
		if buckets > 0 {
			if w.B == nil || *w.B < 0 || *w.B >= buckets {
				return "", errors.New("scan digest: bucket out of range")
			}
			reply.Buckets[*w.B].add(syncScanSum{N: w.N, Sum: sum, Sum2: sum2, Cnt: w.Cnt})
			continue
		}
		if w.Found {
			reply.Names[w.Name] = syncScanSum{N: 1, Sum: sum, Sum2: sum2, Cnt: w.Cnt}
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return "", errors.New("scan digest: response without trailer")
}

func newScanReply(buckets int) syncScanReply {
	if buckets > 0 {
		return syncScanReply{Buckets: make([]syncScanSum, buckets)}
	}
	return syncScanReply{Names: map[string]syncScanSum{}}
}

// ScanCapable reads /v1/transfer/status once per store.
func (b *syncLiveBackend) ScanCapable(ctx context.Context, store string) (bool, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	var status struct{ ScanDigest []string }
	err := b.wait(ctx, "status", store, func() error {
		_, err := b.m.requestOnce(ctx, store, "/v1/transfer/status", nil, &status)
		return err
	})
	if err != nil {
		return false, err
	}
	for _, m := range status.ScanDigest {
		if m == syncScanMode {
			return true, nil
		}
	}
	return false, nil
}

// ScanDigest posts one scan and follows Next continuations; sums add up.
func (b *syncLiveBackend) ScanDigest(ctx context.Context, store string, r syncScanRequest) (syncScanReply, error) {
	reply := newScanReply(r.Buckets)
	names := r.Names
	for len(names) > 0 {
		req := r
		req.Names = names
		var raw bytes.Buffer
		err := func() error {
			ctx, cancel := b.readContext(ctx)
			defer cancel()
			return b.wait(ctx, "scan-digest", store, func() error {
				raw.Reset()
				_, err := b.m.requestOnce(ctx, store, "/v1/transfer/scan-digest", req, &raw)
				return err
			})
		}()
		reply.Calls++
		var api *apiError
		if errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusMethodNotAllowed) {
			return reply, errSyncNoDigest
		}
		if err != nil {
			return reply, err
		}
		b.bytes.Add(int64(raw.Len()))
		next, err := decodeScanDigest(raw.Bytes(), r.Buckets, &reply)
		if err != nil {
			return reply, err
		}
		if next == "" {
			break
		}
		i := 0
		for i < len(names) && names[i] < next {
			i++
		}
		if i == 0 {
			return reply, errors.New("scan digest: continuation made no progress")
		}
		names = names[i:]
	}
	return reply, nil
}

// syncScanState is the per-sync scan negotiation and counters.
type syncScanState struct {
	once     sync.Once
	enabled  atomic.Bool
	reason   string
	mu       sync.Mutex
	perName  map[[2]int64]bool // the previous run of this window had >10% dirty buckets
	names    atomic.Int64      // names compared by scan
	clean    atomic.Int64      // clean buckets (or per-name matches in per-name mode)
	dirty    atomic.Int64      // dirty buckets
	drilled  atomic.Int64      // names sent to the per-name drill-down
	residual atomic.Int64      // names left to checkWindow after the drill-down
	calls    atomic.Int64      // scan requests, continuations included
}

// scanEnabled probes every holder once. Any store without nsum-v1 keeps the
// whole sync on the per-name digest path.
func (s *syncer) scanEnabled(ctx context.Context) bool {
	st := &s.scan
	st.once.Do(func() {
		b, ok := s.b.(syncScanBackend)
		switch {
		case !ok:
			st.reason = "backend"
		case s.o.noScanDigest:
			st.reason = "disabled"
		case s.frontier == nil:
			st.reason = "no mutation frontier"
		case s.o.restartWindow || len(s.o.windows) == 0:
			st.reason = "no bulk windows"
		}
		if st.reason == "" {
			for _, store := range append([]string{s.o.to}, s.o.from...) {
				capable, err := b.ScanCapable(ctx, store)
				if err != nil || !capable {
					st.reason = "store without " + syncScanMode + ": " + store
					if err != nil {
						st.reason += " (" + err.Error() + ")"
					}
					break
				}
			}
		}
		st.perName = map[[2]int64]bool{}
		st.enabled.Store(st.reason == "")
		fields := map[string]any{"enabled": st.reason == "", "mode": syncScanMode}
		if st.reason != "" {
			fields["fallback"], fields["reason"] = "per-name digests", st.reason
		}
		event("sync_scan_digest", fields)
	})
	return st.enabled.Load()
}

func scanSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 1
	}
	return binary.LittleEndian.Uint64(b[:]) | 1
}

// syncScanClean maps a window's effective bounds to the names the scan proved.
type syncScanClean map[[2]int64]map[string]bool

type syncScanCleanKey struct{}

func withScanClean(ctx context.Context, clean syncScanClean) context.Context {
	if len(clean) == 0 {
		return ctx
	}
	return context.WithValue(ctx, syncScanCleanKey{}, clean)
}

// scanUnproven drops names the scan already proved for window key.
func scanUnproven(ctx context.Context, key [2]int64, names []string) []string {
	clean, _ := ctx.Value(syncScanCleanKey{}).(syncScanClean)
	proved := clean[key]
	if len(proved) == 0 {
		return names
	}
	out := make([]string, 0, len(names))
	for _, n := range names {
		if !proved[n] {
			out = append(out, n)
		}
	}
	return out
}

// scanWindows are the effective bulk windows, deduplicated like verifyWindows.
// Keep the exact bounds: both paths count From <= ts < Until, including slots
// spanning Until. Explicit-window proof-v2 fences cover those slots; the
// contained proof-v3 used by full-history checks is not sufficient here.
func (s *syncer) scanWindows() []syncRange {
	horizon := s.verificationHorizon()
	seen := map[[2]int64]bool{}
	var out []syncRange
	for _, w := range s.o.windows {
		w.Until = min(w.Until, horizon)
		key := [2]int64{w.From, w.Until}
		if w.From >= w.Until || seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, w)
	}
	return out
}

// scanRun verifies one sorted run of names over every bulk window and returns
// the names each window proved. Errors keep the run on the per-name path.
func (s *syncer) scanRun(ctx context.Context, round int, names []string) syncScanClean {
	out := syncScanClean{}
	for _, w := range s.scanWindows() {
		clean, err := s.scanWindow(ctx, round, names, w)
		if err != nil {
			if ctx.Err() == nil {
				event("sync_scan_failed", map[string]any{"level": "warn", "round": round, "window": w.Name, "first": names[0], "names": len(names), "error": err.Error(), "fallback": "per-name digests"})
			}
			continue
		}
		out[[2]int64{w.From, w.Until}] = clean
	}
	return out
}

type scanSide struct {
	store string
	names []string
	reply syncScanReply
	err   error
}

// scanAll sends one request per store concurrently: the target with every
// name, each donor with the names it holds.
func (s *syncer) scanAll(ctx context.Context, b syncScanBackend, names []string, w syncRange, buckets int, seed uint64) (*scanSide, []*scanSide, error) {
	target := &scanSide{store: s.o.to, names: names}
	// The scan runs only with a mutation frontier, where every donor is a
	// potential holder (verifyRound widens the masks the same way).
	var donors []*scanSide
	for _, source := range s.o.from {
		if s.isDown(source) {
			return nil, nil, fmt.Errorf("source down: %s", source)
		}
		donors = append(donors, &scanSide{store: source, names: names})
	}
	var wg sync.WaitGroup
	for _, side := range append([]*scanSide{target}, donors...) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			side.reply, side.err = b.ScanDigest(ctx, side.store, syncScanRequest{Mode: syncScanMode, Names: side.names, From: w.From, Until: w.Until, Buckets: buckets, Seed: seed, Lane2: true})
			s.scan.calls.Add(int64(side.reply.Calls))
		}()
	}
	wg.Wait()
	for _, side := range append([]*scanSide{target}, donors...) {
		if side.err != nil {
			if errors.Is(side.err, errSyncStoreDown) {
				s.markDown(side.store, side.err)
			}
			return nil, nil, fmt.Errorf("%s scan digest: %w", side.store, side.err)
		}
	}
	return target, donors, nil
}

// nameClean: the target holds the name and its sums equal the donors' sums.
func scanNameClean(target *scanSide, donors []*scanSide, name string) bool {
	t, ok := target.reply.Names[name]
	if !ok {
		return false
	}
	var d syncScanSum
	for _, side := range donors {
		d.add(side.reply.Names[name])
	}
	return t.Sum == d.Sum && t.Sum2 == d.Sum2 && t.Cnt == d.Cnt
}

func (s *syncer) scanWindow(ctx context.Context, round int, names []string, w syncRange) (map[string]bool, error) {
	b := s.b.(syncScanBackend)
	key := [2]int64{w.From, w.Until}
	s.scan.mu.Lock()
	perName := s.scan.perName[key]
	s.scan.mu.Unlock()
	buckets := 0
	if !perName {
		buckets = max(1, len(names)/syncScanNamesPerBucket)
	}
	seed := scanSeed()
	clean := make(map[string]bool, len(names))
	var drill []string
	var dirtyIDs []int
	if buckets > 0 {
		target, donors, err := s.scanAll(ctx, b, names, w, buckets, seed)
		if err != nil {
			return nil, err
		}
		members := make([][]string, buckets)
		for _, n := range names {
			id := int(chunkstore.NameHash(seed, n) % uint64(buckets))
			members[id] = append(members[id], n)
		}
		for id := range buckets {
			t := target.reply.Buckets[id]
			var d syncScanSum
			for _, side := range donors {
				d.add(side.reply.Buckets[id])
			}
			if t.N == len(members[id]) && t.Sum == d.Sum && t.Sum2 == d.Sum2 && t.Cnt == d.Cnt {
				for _, n := range members[id] {
					clean[n] = true
				}
				continue
			}
			dirtyIDs = append(dirtyIDs, id)
			drill = append(drill, members[id]...)
		}
		s.scan.clean.Add(int64(buckets - len(dirtyIDs)))
		s.scan.dirty.Add(int64(len(dirtyIDs)))
		if float64(len(dirtyIDs)) > syncScanDirtyFallback*float64(buckets) {
			s.scan.mu.Lock()
			s.scan.perName[key] = true
			s.scan.mu.Unlock()
		}
		// Drill-down names keep catalog order for the per-name request.
		sort.Strings(drill)
	} else {
		drill = names
		s.scan.mu.Lock()
		delete(s.scan.perName, key) // try buckets again for the next run
		s.scan.mu.Unlock()
	}
	s.scan.names.Add(int64(len(names)))
	drilled := 0
	if len(drill) > 0 {
		s.scan.drilled.Add(int64(len(drill)))
		target, donors, err := s.scanAll(ctx, b, drill, w, 0, seed)
		if err != nil {
			return nil, err
		}
		for _, n := range drill {
			if scanNameClean(target, donors, n) {
				clean[n] = true
				drilled++
			}
		}
	}
	residual := len(names) - len(clean)
	s.scan.residual.Add(int64(residual))
	row := syncRow{Kind: "scan_verified", Round: round, Window: w.Name, First: names[0], Last: names[len(names)-1], Names: len(names), Buckets: buckets, ScanSlotRule: syncScanSlotRule,
		ScanSeed: strconv.FormatUint(seed, 16), ScanDirty: dirtyIDs, ScanClean: len(clean), ScanFrom: w.From, ScanUntil: w.Until}
	if err := s.j.append(row); err != nil {
		return nil, err
	}
	event("sync_scan_window", map[string]any{"round": round, "window": w.Name, "first": row.First, "names": len(names), "buckets": buckets,
		"dirty_buckets": len(dirtyIDs), "drill_down_names": len(drill), "drill_down_clean": drilled, "to_point_path": residual})
	return clean, nil
}

// syncPreStamps are a batch's mutation proofs read before its run was
// scanned. verifyFrontierBatch uses them as its "before" fence, so the
// before/after bracket spans the scan too and a write after the stamps can
// never be recorded as verified.
type syncPreStamps struct {
	names  []string
	before []syncProof
	donors []syncProof
	info   map[string][]syncArchive
	v2     bool
	clean  syncScanClean
}

type syncPreStampsKey struct{}

func preStampsFor(ctx context.Context, names []string) *syncPreStamps {
	pre, _ := ctx.Value(syncPreStampsKey{}).(*syncPreStamps)
	if pre == nil || len(pre.names) != len(names) || len(pre.before) != len(names) {
		return nil
	}
	for i := range names {
		if pre.names[i] != names[i] {
			return nil
		}
	}
	return pre
}

// scanPrepare reads every chunk's fences, then scans the run. A chunk whose
// fences failed keeps today's path (its worker reads them again).
func (s *syncer) scanPrepare(ctx context.Context, round int, chunks []*syncPreStamps) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, max(1, s.o.verifyConcurrency()))
	ok := make([]bool, len(chunks))
	for i, c := range chunks {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			var err error
			c.before, c.v2, err = s.proofStampsMetadata(ctx, c.names, &c.donors, &c.info)
			if !c.v2 {
				c.donors = nil
			}
			ok[i] = err == nil
		}()
	}
	wg.Wait()
	var names []string
	for i, c := range chunks {
		if ok[i] {
			names = append(names, c.names...)
		} else {
			c.before = nil // preStampsFor rejects it
		}
	}
	if len(names) == 0 || ctx.Err() != nil {
		return
	}
	clean := s.scanRun(ctx, round, names)
	for _, c := range chunks {
		c.clean = clean
	}
}

// parseVerifyUntil accepts Unix seconds or RFC3339.
func parseVerifyUntil(v string) (int64, error) {
	if v == "" || v == "0" {
		return 0, nil // unset; resume re-applies saved flags verbatim
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n <= 0 {
			return 0, errors.New("--verify-until must be positive")
		}
		return n, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return 0, fmt.Errorf("--verify-until %q: want Unix seconds or RFC3339", v)
	}
	return t.Unix(), nil
}

func (o syncOptions) scanRun() int {
	if o.scanRunNames > 0 {
		return min(o.scanRunNames, syncScanMaxNames)
	}
	return syncScanMaxNames
}
