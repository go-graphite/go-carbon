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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Bulk window workers scan the names selected by their mutation frontier.
// A matching bucket avoids the per-name window read. The ordinary digest and
// point comparison handles uncertain buckets and stores without nsum-v2.
const (
	syncScanMode           = "nsum-v2"
	syncScanSlotRule       = "timestamp-step-v2"
	syncScanMaxNames       = 65536
	syncScanNamesPerBucket = 16
)

type syncFencedScanKey struct{}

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

// syncScanBackend is optional: stores that do not advertise nsum-v2 keep the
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
	names    atomic.Int64 // names compared by scan
	clean    atomic.Int64 // clean buckets (or per-name matches in per-name mode)
	dirty    atomic.Int64 // dirty buckets
	residual atomic.Int64 // names left to checkWindow after the drill-down
	calls    atomic.Int64 // scan requests, continuations included
}

// scanEnabled probes every holder once. Any store without nsum-v2 keeps the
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

func (s *syncer) scanWindowPending(ctx context.Context, round int, names []string, w syncRange) []string {
	clean, err := s.scanWindow(ctx, round, names, w)
	if err != nil {
		if ctx.Err() == nil {
			event("sync_scan_failed", map[string]any{"level": "warn", "round": round, "window": w.Name, "first": names[0], "names": len(names), "error": err.Error(), "fallback": "per-name digests"})
		}
		return names
	}
	if len(clean) == 0 {
		return names
	}
	pending := make([]string, 0, len(names)-len(clean))
	for _, n := range names {
		if !clean[n] {
			pending = append(pending, n)
		}
	}
	return pending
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
			finish, err := s.redo.begin(ctx, "scan", side.store, side.names, w.From, w.Until)
			if err != nil {
				side.err = err
				return
			}
			side.reply, side.err = b.ScanDigest(ctx, side.store, syncScanRequest{Mode: syncScanMode, Names: side.names, From: w.From, Until: w.Until, Buckets: buckets, Seed: seed, Lane2: true})
			finish(side.err == nil)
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

func (s *syncer) scanWindow(ctx context.Context, round int, names []string, w syncRange) (map[string]bool, error) {
	b := s.b.(syncScanBackend)
	buckets := max(1, (len(names)+syncScanNamesPerBucket-1)/syncScanNamesPerBucket)
	seed := scanSeed()
	target, donors, err := s.scanAll(ctx, b, names, w, buckets, seed)
	if err != nil {
		return nil, err
	}
	compareStart := time.Now()
	memberCounts := make([]int, buckets)
	bucketIDs := make([]int, len(names))
	for i, n := range names {
		id := int(chunkstore.NameHash(seed, n) % uint64(buckets))
		bucketIDs[i] = id
		memberCounts[id]++
	}
	dirtyBuckets := make([]bool, buckets)
	var dirtyIDs []int
	for id := range buckets {
		t := target.reply.Buckets[id]
		var d syncScanSum
		for _, side := range donors {
			d.add(side.reply.Buckets[id])
		}
		if t.N != memberCounts[id] || t.Sum != d.Sum || t.Sum2 != d.Sum2 || t.Cnt != d.Cnt {
			dirtyBuckets[id] = true
			dirtyIDs = append(dirtyIDs, id)
		}
	}
	clean := make(map[string]bool, len(names))
	for i, n := range names {
		if !dirtyBuckets[bucketIDs[i]] {
			clean[n] = true
		}
	}
	s.prog.compareNanos.Add(int64(time.Since(compareStart)))
	residual := len(names) - len(clean)
	s.scan.names.Add(int64(len(names)))
	s.scan.clean.Add(int64(buckets - len(dirtyIDs)))
	s.scan.dirty.Add(int64(len(dirtyIDs)))
	s.scan.residual.Add(int64(residual))
	row := syncRow{Kind: "scan_verified", Round: round, Window: w.Name, First: names[0], Last: names[len(names)-1], Names: len(names), Buckets: buckets, ScanSlotRule: syncScanSlotRule,
		ScanSeed: strconv.FormatUint(seed, 16), ScanDirty: dirtyIDs, ScanClean: len(clean), ScanFrom: w.From, ScanUntil: w.Until}
	if err := s.j.append(row); err != nil {
		return nil, err
	}
	return clean, nil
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
