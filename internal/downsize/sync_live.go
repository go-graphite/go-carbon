package downsize

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"

	"github.com/go-graphite/go-carbon/internal/storehttp"
)

// syncLiveBackend reaches real stores: catalogs through buckyd
// /v1/transfer/list, retentions and points through carbonserver v3 info and
// multi-fetch, and copies through the plan-free copy engine (planFreeCopy),
// which owns batching, retries and its own resume journal.
type syncLiveOptions struct {
	auth         *hostTokenCache
	authOrigins  []string
	rate         *syncRateLimit
	noCopy       bool
	copyTemplate *copyOptions
	carbonPort   int
	copyStreams  int
	// A frozen donor must already have the requested bounded proof scopes.
	requireRegisteredProofs string
	// sourceStreams caps copy streams per donor at min(budget, donor, target)
	// max_transfers; donors absent here use copyStreams.
	sourceStreams map[string]int
	// copyEngine is metric (default) or native: absent names take the native
	// bulk path when both stores serve it, everything else the metric engine.
	copyEngine   string
	tokenEnv     string
	hostWait     time.Duration
	copyAttempts int
	copyBytes    int64
	copyIdle     time.Duration
}

type syncLiveBackend struct {
	health               *targetHealthGate
	o                    syncLiveOptions
	m                    *mover
	client               *http.Client
	copy                 func(context.Context, copyOptions) error
	listLimit            atomic.Int64 // learned catalog page cap after a truncated JSON response
	readOnlyOrigins      sync.Map     // origin -> bool, advertised source read API
	infoLimits           sync.Map     // store -> *atomic.Int64, learned metadata request cap
	bytes                atomic.Int64 // response bytes read for verification
	waiting              atomic.Int64
	waitLogMu            sync.Mutex
	waitLog              time.Time
	readTimeout          time.Duration                // tests may shorten the verification read budget
	retryTick            time.Duration                // tests may shorten restart waits
	windowDeferredEvent  func(string, map[string]any) // nil uses event
	windowRangeNames     int                          // zero uses the native range limit
	waits                atomic.Int64                 // retries while a store was unavailable
	busy                 atomic.Int64                 // retries after 429 (all transfer slots taken)
	timings              sync.Map                     // phase + store -> *syncIOTime
	noContainedProofs    sync.Map                     // store -> struct{}, rejected proof-v3 in this process
	windowSelectionSlots sync.Map                     // source -> *windowSelectionCapacity
	windowBudget         windowBudgets                // per-process native window range retry budgets
	evidenceOnce         sync.Once
	evidenceSlots        chan struct{} // expiration-evidence requests in flight, all stores
	windowMu             sync.RWMutex
	windowSources        *nativeController // scoped to the missing-window scan
	windowCopySources    *nativeController // committed history is for repair, never absence proofs
	windowPinned         time.Time
	windowRestarted      atomic.Bool
	nativeCaps           sync.Map // origin -> syncNativeCapability
	nativeFallbackLogged sync.Map // "source target" -> true
	pullSlots            sync.Map // source -> chan struct{}: pulls in flight across overlapping waves
	sizers               sync.Map // source -> *batchSizer: learned bytes per name across waves
}

// copyPullSlots bounds one donor's pulls in flight to its stream budget,
// across every wave copying from it at the same time.
func (b *syncLiveBackend) copyPullSlots(source string) chan struct{} {
	v, _ := b.pullSlots.LoadOrStore(source, make(chan struct{}, max(1, b.copyStreams(source))))
	return v.(chan struct{})
}

func (b *syncLiveBackend) copySizer(source string) *batchSizer {
	v, _ := b.sizers.LoadOrStore(source, &batchSizer{perName: copyInitialBytesPerName})
	return v.(*batchSizer)
}

// copyPipelineDepth: waves of one donor copying at once. A wave's stragglers
// then hold only their own pull slots; the next waves' prechecks, probes and
// batches use the rest of the donor's stream budget.
func (b *syncLiveBackend) copyPipelineDepth(string) int { return syncCopyPipelineDepth }

// syncIOTime reports cumulative request time, including retries. Concurrent
// calls overlap, so these seconds measure work, not elapsed phase time.
type syncIOTime struct {
	calls  atomic.Int64
	nanos  atomic.Int64
	active atomic.Int64
	peak   atomic.Int64
}
type syncIOTiming struct {
	Operation string  `json:"operation"`
	Store     string  `json:"store"`
	Calls     int64   `json:"calls"`
	Seconds   float64 `json:"seconds"`
	Active    int64   `json:"active"`
	Peak      int64   `json:"peak"`
}

func (b *syncLiveBackend) recordTime(operation, store string) func() {
	started := time.Now()
	v, _ := b.timings.LoadOrStore([2]string{operation, store}, &syncIOTime{})
	t := v.(*syncIOTime)
	active := t.active.Add(1)
	for peak := t.peak.Load(); active > peak; peak = t.peak.Load() {
		if t.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	return func() { t.active.Add(-1); t.nanos.Add(int64(time.Since(started))); t.calls.Add(1) }
}
func (b *syncLiveBackend) syncTimings() []syncIOTiming {
	var out []syncIOTiming
	b.timings.Range(func(key, value any) bool {
		k, v := key.([2]string), value.(*syncIOTime)
		out = append(out, syncIOTiming{k[0], k[1], v.calls.Load(), float64(v.nanos.Load()) / float64(time.Second), v.active.Load(), v.peak.Load()})
		return true
	})
	sort.Slice(out, func(i, j int) bool {
		if out[i].Operation != out[j].Operation {
			return out[i].Operation < out[j].Operation
		}
		return out[i].Store < out[j].Store
	})
	return out
}

func (b *syncLiveBackend) syncStats() (int64, int64, int64) {
	return b.bytes.Load(), b.waits.Load(), b.busy.Load()
}

// syncBusyDelay is the pause before retrying a 429: a store answers 429 when
// all its transfer slots are taken, and a slot frees within one request's
// time, so the retry comes soon (25 ms doubling to 1 s) with full jitter so
// parallel streams do not retry in step.
func syncBusyDelay(busy int) time.Duration {
	ceiling := min(25*time.Millisecond<<min(busy, 6), time.Second)
	return ceiling/2 + rand.N(ceiling/2+1)
}

// syncTLSCurves omits Go's default post-quantum hybrid key shares. The
// load balancer in front of the CarbonAPI read-back endpoint closes TLS 1.3
// handshakes that offer them (EOF before any response), while classic
// X25519/P-256 handshakes succeed; GODEBUG switches do not restore them.
var syncTLSCurves = []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384}

func syncHTTPTransport() *http.Transport {
	return &http.Transport{MaxIdleConnsPerHost: 64, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, CurvePreferences: syncTLSCurves}}
}

func newSyncLiveBackend(o syncLiveOptions) *syncLiveBackend {
	m := &mover{options: options{engine: "metric", tokenEnv: o.tokenEnv, tick: 2 * time.Second, transferIdle: defaultTransferIdle},
		// Digest handlers send headers after processing the entire batch. A
		// shorter header deadline discards healthy work queued behind store
		// reads and can make every retry repeat the same unfinished batch.
		// The overall request deadline and caller context still bound each call.
		client: &http.Client{Timeout: 10 * time.Minute, Transport: storehttp.NewTransport(syncHTTPTransport()), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	b := &syncLiveBackend{o: o, m: m, client: &http.Client{Timeout: 10 * time.Minute, Transport: storehttp.NewTransport(syncHTTPTransport())}, copy: planFreeCopy}

	restarted := func(origin string) {
		b.readOnlyOrigins.Delete(origin)
		b.m.binaryProofs.Delete(origin)
		b.windowSelectionSlots.Delete(origin)
		b.windowRestarted.Store(true)
	}
	b.m.client.Transport.(*storehttp.Transport).OnRestart = restarted
	b.client.Transport.(*storehttp.Transport).OnRestart = restarted
	withSyncJWT(b.m.client, o.auth, o.authOrigins...)
	withSyncJWT(b.client, o.auth, o.authOrigins...)
	return b
}

// readContext bounds a read and all of its restart/busy retries together.
// Keep the existing ten-minute allowance for healthy batched work. Expiration
// returns to verification's split/skip path, with its parent still usable.
func (b *syncLiveBackend) readContext(ctx context.Context) (context.Context, context.CancelFunc) {
	// A canceled wait leaves ctx canceled; callers observe it through the read.
	_ = b.health.wait(ctx)
	return b.readDeadline(ctx)
}

func (b *syncLiveBackend) readDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := b.readTimeout
	if budget <= 0 {
		budget = 10 * time.Minute
	}
	return context.WithTimeout(ctx, budget)
}

// carbon maps a buckyd origin to the same host's carbonserver.
func (b *syncLiveBackend) carbon(store string) (string, error) {
	u, err := url.Parse(store)
	if err != nil {
		return "", err
	}
	return u.Scheme + "://" + net.JoinHostPort(u.Hostname(), strconv.Itoa(b.o.carbonPort)), nil
}

// A stopped source has no carbonserver. Its authenticated buckyd listener also
// provides exact-name v3 reads; ordinary daemons retain their carbonserver port.
func (b *syncLiveBackend) readBase(ctx context.Context, store string) (string, error) {
	if !slices.Contains(b.o.authOrigins, store) {
		return b.carbon(store)
	}
	value, ok := b.readOnlyOrigins.Load(store)
	if !ok {
		var status struct{ ReadOnlySource bool }
		if err := b.wait(ctx, "source read API", store, func() error {
			_, err := b.m.requestOnce(ctx, store, "/v1/transfer/status", nil, &status)
			return err
		}); err != nil {
			return "", err
		}
		value = status.ReadOnlySource
		b.readOnlyOrigins.Store(store, value)
	}
	if value.(bool) {
		return store, nil
	}
	return b.carbon(store)
}

type syncHTTPError struct {
	status int
	body   string
}

func (e *syncHTTPError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.status, e.body) }

// wait keeps restart failures inside the current operation, without a deadline.
// A 429 retains its busy budget. Other API/validation errors return immediately.
// Jittered backoff caps at 30s and wait logs are limited to once per minute.
func (b *syncLiveBackend) wait(ctx context.Context, what, store string, call func() error) error {
	defer b.recordTime(what, store)()
	if once, _ := ctx.Value(syncWindowAttemptKey{}).(bool); once {
		return call()
	}
	delay := b.retryTick
	if delay <= 0 {
		delay = 2 * time.Second
	}
	var waiting bool
	defer func() {
		if waiting {
			b.waiting.Add(-1)
			observeStoreWait(-1, false)
		}
	}()
	var since time.Time
	busy := 0
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil || ctx.Err() != nil {
			return err
		}
		var httpErr *syncHTTPError
		var api *apiError
		status := 0
		if errors.As(err, &httpErr) {
			status = httpErr.status
		} else if errors.As(err, &api) {
			status = api.Status
		}
		if status != http.StatusTooManyRequests && !restartCopyError(err) {
			return err
		}
		if since.IsZero() {
			since = time.Now()
		}
		if !restartCopyError(err) && time.Since(since) > b.o.hostWait {
			return fmt.Errorf("%s %s: %w for %s: %w", what, store, errSyncStoreDown, b.o.hostWait, err)
		}
		if status == http.StatusTooManyRequests {
			b.busy.Add(1)
			if err := sleepContext(ctx, syncBusyDelay(busy)); err != nil {
				return err
			}
			busy++
			continue
		}
		// Retire ephemeral state before the next attempt. In-flight requests
		// keep their connections and borrowed pins until they finish.
		if !storehttp.LocalError(err) {
			b.windowSelectionSlots.Delete(store)
			b.expireWindowPins()
		}
		b.waits.Add(1)
		delta := int64(0)
		if !waiting {
			waiting = true
			b.waiting.Add(1)
			delta = 1
		}
		observeStoreWait(delta, true)
		b.waitLogMu.Lock()
		if time.Since(b.waitLog) >= time.Minute {
			b.waitLog = time.Now()
			event("sync_host_wait", map[string]any{"level": "warn", "waiting_seconds": time.Since(since).Seconds(), "state": "waiting for store", "what": what, "store": store, "attempt": attempt, "delay_seconds": delay.Seconds(), "error": err.Error()})
		}
		b.waitLogMu.Unlock()
		if attempt == 1 && restartCopyError(err) {
			continue
		}
		if err := sleepContext(ctx, delay/2+rand.N(delay/2+1)); err != nil {
			return err
		}
		delay = min(2*delay, 30*time.Second)
	}
}

func (b *syncLiveBackend) List(ctx context.Context, store, prefix, after string, limit int) ([]string, error) {
	if learned := b.listLimit.Load(); learned > 0 {
		limit = min(limit, int(learned))
	}
	query := url.Values{"after": {after}, "limit": {strconv.Itoa(limit)}}
	if prefix != "" {
		query.Set("prefix", prefix)
	}
	var page []string
	err := b.wait(ctx, "list", store, func() error {
		for {
			page = nil
			_, err := b.m.requestOnce(ctx, store, "/v1/transfer/list?"+query.Encode(), nil, &page)
			if !errors.Is(err, io.ErrUnexpectedEOF) || limit <= 1 {
				return err
			}
			// A count-bounded long-name page can exceed the decoder byte cap.
			// Retry the same cursor and remember the smaller page size.
			limit /= 2
			b.listLimit.Store(int64(limit))
			query.Set("limit", strconv.Itoa(limit))
			event("sync_list_page_reduced", map[string]any{"store": store, "limit": limit, "error": err.Error()})
		}
	})
	return page, err
}

func (b *syncLiveBackend) post(ctx context.Context, url string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-carbonapi-v3-pb")
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	b.bytes.Add(int64(len(data)))
	if resp.StatusCode != http.StatusOK {
		return nil, &syncHTTPError{resp.StatusCode, string(bytes.TrimSpace(data[:min(len(data), 300)]))}
	}
	return data, nil
}

// Older info handlers report a request-body read timeout as HTTP 400 with
// this format error. Our request is a locally marshaled v3 protobuf, so retry
// that exact legacy response as a truncated read, within the current batch.
// Keep other validation errors terminal and never interpret it as absence.
func (b *syncLiveBackend) postInfo(ctx context.Context, base string, body []byte) ([]byte, error) {
	// New servers omit absent names in one response. Older servers ignore the
	// option and retain the existing 404 bisection below.
	data, err := b.post(ctx, base+"/info/?format=carbonapi_v3_pb&allowPartial=1", body)
	var h *syncHTTPError
	if errors.As(err, &h) && h.status == http.StatusBadRequest && h.body == "Bad request (unsupported format)" {
		// Classify a legacy partial-body response as a truncated read for retry.
		return nil, fmt.Errorf("info body read failed (%s): %w", err.Error(), io.ErrUnexpectedEOF)
	}
	return data, err
}

// syncDigestWire mirrors buckyd's /v1/transfer/digest response.
type syncDigestWire struct {
	Name     string
	Mode     string
	Found    bool
	Archives []syncDigest
}

// Digest asks buckyd for per-archive digests. 404/405 (an older build
// without the endpoint) is errSyncNoDigest so the caller reads points.
func (b *syncLiveBackend) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	request := struct {
		Names       []string
		From, Until int64
	}{names, from, until}
	var reply []syncDigestWire
	err := b.wait(ctx, "digest", store, func() error {
		reply = nil
		_, err := b.m.requestOnce(ctx, store, "/v1/transfer/digest", request, &reply)
		return err
	})
	var api *apiError
	if errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusMethodNotAllowed) {
		return nil, errSyncNoDigest
	}
	if err != nil {
		return nil, err
	}
	out := make(map[string][]syncDigest, len(reply))
	for _, r := range reply {
		if r.Found {
			out[r.Name] = r.Archives
		}
	}
	return out, nil
}

// Proofs returns metadata-only mutation fences, including explicit absence.
// Empty tokens mean unknown ownership. Old endpoints cannot authorize reuse.
func (b *syncLiveBackend) Proofs(ctx context.Context, store string, names []string) ([]string, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	request := struct {
		Names []string
		Mode  string
	}{names, "proof-v1"}
	var reply []struct{ Name, Mode, Proof string }
	err := b.wait(ctx, "proof", store, func() error {
		reply = nil
		_, err := b.m.requestOnce(ctx, store, "/v1/transfer/digest", request, &reply)
		return err
	})
	var api *apiError
	if errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusMethodNotAllowed || api.Status == http.StatusBadRequest) {
		return nil, errSyncNoProof
	}
	if err != nil {
		return nil, err
	}
	if len(reply) != len(names) {
		return nil, errSyncNoProof
	}
	out := make([]string, len(names))
	for i, r := range reply {
		if r.Mode != "proof-v1" || r.Name != names[i] {
			return nil, errSyncNoProof
		}
		out[i] = r.Proof
	}
	return out, nil
}

// WindowProofs negotiates durable proof-v2 without weakening old endpoints.
func (b *syncLiveBackend) WindowProofs(ctx context.Context, host string, names []string, from, until int64) ([]string, error) {
	proofs, _, err := b.WindowProofsPresence(ctx, host, names, from, until)
	return proofs, err
}

// WindowProofsPresence retains the explicit native absence already returned by
// proof-v2. Unknown proofs and old responses never establish absence.
func (b *syncLiveBackend) WindowProofsPresence(ctx context.Context, host string, names []string, from, until int64) ([]string, []bool, error) {
	return b.windowProofsMode(ctx, host, names, from, until, "proof-v2")
}

// ContainedWindowProofsPresence requests proof-v3: slots wholly inside the
// window. Older stores reject the mode, and the caller falls back to proof-v2.
// A rejection is remembered for the process, so one run never mixes modes.
func (b *syncLiveBackend) ContainedWindowProofsPresence(ctx context.Context, host string, names []string, from, until int64) ([]string, []bool, error) {
	if _, rejected := b.noContainedProofs.Load(host); rejected {
		return nil, nil, errSyncNoProof
	}
	proofs, absent, err := b.windowProofsMode(ctx, host, names, from, until, "proof-v3")
	if errors.Is(err, errSyncNoProof) {
		b.noContainedProofs.Store(host, struct{}{})
	}
	return proofs, absent, err
}

func (b *syncLiveBackend) windowProofsMode(ctx context.Context, host string, names []string, from, until int64, mode string) ([]string, []bool, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	request := struct {
		Names       []string
		Mode        string
		From, Until int64
	}{names, mode, from, until}
	var reply []struct {
		Name, Mode, Proof, Reason string
		Found                     *bool
	}
	err := b.wait(ctx, "proof", host, func() error {
		reply = nil
		_, e := b.m.requestOnce(ctx, host, "/v1/transfer/digest", request, &reply)
		return e
	})
	var api *apiError
	if errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusMethodNotAllowed || api.Status == http.StatusBadRequest) {
		return nil, nil, errSyncNoProof
	}
	if err != nil {
		return nil, nil, err
	}
	if len(reply) != len(names) {
		return nil, nil, errSyncNoProof
	}
	out := make([]string, len(names))
	absent := make([]bool, len(names))
	for i, r := range reply {
		if r.Mode != mode || r.Name != names[i] {
			return nil, nil, errSyncNoProof
		}
		// The first read of a missing scope can register it, yet the response
		// still reflects the pre-registration snapshot. Refuse that token on
		// a frozen donor. A proven native absence has no scope to register.
		if host == b.o.requireRegisteredProofs && (r.Found == nil || *r.Found && (r.Reason == "" || r.Reason == "unknown mutation path")) {
			continue
		}
		out[i] = r.Proof
		absent[i] = r.Found != nil && !*r.Found && r.Proof != ""
	}
	return out, absent, nil
}

// SumDigest requires an explicit mode echo: older endpoints can ignore Mode
// and return SHA digests with a superficially identical wire shape.
func (b *syncLiveBackend) SumDigest(ctx context.Context, store string, names []string, step, from, until int64) (map[string][]syncDigest, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	request := struct {
		Names       []string
		Mode        string
		Step        int64
		From, Until int64
	}{names, "sum-v1", step, from, until}
	var reply []syncDigestWire
	err := b.wait(ctx, "digest", store, func() error {
		reply = nil
		_, err := b.m.requestOnce(ctx, store, "/v1/transfer/digest", request, &reply)
		return err
	})
	var api *apiError
	if errors.As(err, &api) && (api.Status == http.StatusNotFound || api.Status == http.StatusMethodNotAllowed || api.Status == http.StatusBadRequest) {
		return nil, errSyncNoDigest
	}
	if err != nil {
		return nil, err
	}
	if len(reply) != len(names) {
		return nil, errSyncNoDigest
	}
	out := make(map[string][]syncDigest, len(reply))
	for i, r := range reply {
		if r.Mode != "sum-v1" || r.Name != names[i] {
			return nil, errSyncNoDigest
		}
		if r.Found {
			out[r.Name] = r.Archives
		}
	}
	return out, nil
}

// Info returns retentions for the names carbonserver knows. A batch 404 does
// not identify the missing name. Recursively split failing batches,
// preserving healthy sub-batches and omitting only individual absent names.
func (b *syncLiveBackend) Info(ctx context.Context, store string, names []string) (map[string][]syncArchive, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	base, err := b.readBase(ctx, store)
	if err != nil {
		return nil, err
	}
	value, _ := b.infoLimits.LoadOrStore(store, &atomic.Int64{})
	cap := value.(*atomic.Int64)
	out := map[string][]syncArchive{}
	var walk func([]string) error
	walk = func(names []string) error {
		for cursor := 0; cursor < len(names); {
			count := len(names) - cursor
			if learned := cap.Load(); learned > 0 {
				count = min(count, int(learned))
			}
			var data []byte
			err := b.wait(ctx, "info", store, func() error {
				for {
					body, err := (&protov3.MultiGlobRequest{Metrics: names[cursor : cursor+count]}).MarshalVT()
					if err != nil {
						return err
					}
					data, err = b.postInfo(ctx, base, body)
					if ctx.Err() != nil || count <= 1 || !syncInfoTooLarge(err) {
						return err
					}
					// A slow batch can outlive the server's write deadline. Retry
					// this cursor with fewer names, retaining every unprocessed name.
					count /= 2
					for old := cap.Load(); old == 0 || int64(count) < old; old = cap.Load() {
						if cap.CompareAndSwap(old, int64(count)) {
							break
						}
					}
					event("sync_info_batch_reduced", map[string]any{"store": store, "limit": count, "error": err.Error()})
				}
			})
			var httpErr *syncHTTPError
			if errors.As(err, &httpErr) && httpErr.status == http.StatusNotFound {
				if count > 1 {
					mid := cursor + count/2
					for _, half := range [][]string{names[cursor:mid], names[mid : cursor+count]} {
						if err := walk(half); err != nil {
							return err
						}
					}
				}
			} else {
				if err != nil {
					return err
				}
				var resp protov3.MultiMetricsInfoResponse
				if err := resp.UnmarshalVT(data); err != nil {
					return fmt.Errorf("decode info from %s: %w", base, err)
				}
				for _, m := range resp.Metrics {
					archives := make([]syncArchive, 0, len(m.Retentions))
					for _, r := range m.Retentions {
						archives = append(archives, syncArchive{Step: r.SecondsPerPoint, Points: r.NumberOfPoints})
					}
					out[m.Name] = archives
				}
			}
			cursor += count
		}
		return nil
	}
	return out, walk(names)
}

func syncInfoTooLarge(err error) bool {
	var timeout net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		(errors.As(err, &timeout) && timeout.Timeout())
}

func (b *syncLiveBackend) Fetch(ctx context.Context, store string, names []string, from, until int64) (map[string]syncSeries, error) {
	ctx, cancel := b.readContext(ctx)
	defer cancel()
	base, err := b.readBase(ctx, store)
	if err != nil {
		return nil, err
	}
	req := protov3.MultiFetchRequest{Metrics: make([]*protov3.FetchRequest, len(names))}
	for i, n := range names {
		req.Metrics[i] = &protov3.FetchRequest{Name: n, PathExpression: n, StartTime: from, StopTime: until}
	}
	body, err := req.MarshalVT()
	if err != nil {
		return nil, err
	}
	var data []byte
	err = b.wait(ctx, "fetch", store, func() error {
		data, err = b.post(ctx, base+"/render/?format=carbonapi_v3_pb", body)
		return err
	})
	var httpErr *syncHTTPError
	if errors.As(err, &httpErr) && httpErr.status == http.StatusNotFound {
		return map[string]syncSeries{}, nil
	}
	if err != nil {
		return nil, err
	}
	var resp protov3.MultiFetchResponse
	if err := resp.UnmarshalVT(data); err != nil {
		return nil, fmt.Errorf("decode render from %s: %w", base, err)
	}
	out := make(map[string]syncSeries, len(resp.Metrics))
	for _, m := range resp.Metrics {
		out[m.Name] = syncSeries{Start: m.StartTime, Step: m.StepTime, Values: m.Values}
	}
	return out, nil
}

// copyStreams is the copy stream budget for one donor.
func (b *syncLiveBackend) copyStreams(source string) int {
	if n := b.o.sourceStreams[source]; n > 0 {
		return n
	}
	return b.o.copyStreams
}

// copyWaveNames sizes a donor's absent-name wave: its verify batch times its
// own stream budget, and at least syncNativeWaveRanges native ranges, so one
// wave's precheck and donor snapshot serve many target imports.
func (b *syncLiveBackend) copyWaveNames(source string, batch int) int {
	wave := batch * max(1, b.copyStreams(source))
	if b.o.copyEngine == syncCopyEngineNative {
		wave = max(wave, syncNativeWaveRanges*int(nativeRangeNames))
	}
	return wave
}

func (b *syncLiveBackend) copyOptions(source, target, names, journal string, maxFailures int) copyOptions {
	maxBytes, idle := b.o.copyBytes, b.o.copyIdle
	if maxBytes == 0 {
		maxBytes = copyDefaultBatchBytes
	}
	if idle == 0 {
		idle = defaultTransferIdle
	}
	o := copyOptions{health: b.health, onWaiting: func(waiting bool) {
		if waiting {
			b.waiting.Add(1)
		} else {
			b.waiting.Add(-1)
		}
	}, auth: b.o.auth, rate: b.o.rate, froms: []string{source}, to: target, names: names, state: journal, engine: "metric", tokenEnv: b.o.tokenEnv,
		streams: b.copyStreams(source), maxBytes: maxBytes, maxNames: 8192, maxFailures: maxFailures,
		tick: 2 * time.Second, maxBackoff: 30 * time.Second, transferIdle: idle, stallTimeout: 30 * time.Minute,
		pullSlots: b.copyPullSlots(source), sizer: b.copySizer(source)}
	if b.o.copyTemplate != nil {
		template := b.o.copyTemplate
		o.maxNames, o.tick, o.maxBackoff, o.stallTimeout = template.maxNames, template.tick, template.maxBackoff, template.stallTimeout
		o.progressInterval, o.debtGuard, o.policy = template.progressInterval, template.debtGuard, template.policy
	}
	return o
}

type syncCopyProgressKey struct{}
type syncCopyDurableProgressKey struct{}

// Copy runs the copy engine over a name list. A one-name probe first detects
// a target that refuses the source (403: not in its transfer-sources), so a
// refused source costs one request instead of a split per name. Engine
// aborts (a store restarting) are rerun from its journal up to
// --copy-attempts; names still failing are reported, not fatal.
func (b *syncLiveBackend) Copy(ctx context.Context, source, target string, names []string, journal string) (syncCopyResult, error) {
	if err := b.health.wait(ctx); err != nil {
		return syncCopyResult{}, err
	}
	if b.o.noCopy {
		return syncCopyResult{Failed: append([]string(nil), names...)}, nil
	}
	defer b.recordTime("copy", source)()
	progress, _ := ctx.Value(syncCopyDurableProgressKey{}).(func(int64, bool))
	namesPath, err := syncCopyInput(journal, names)
	if err != nil {
		return syncCopyResult{}, err
	}
	if result, handled, err := b.resumeAbsentCopy(ctx, source, target, names, namesPath, journal, progress); handled || err != nil {
		return result, err
	}
	if copied, err := b.nativeCopy(ctx, source, target, names, namesPath, journal, progress); err != nil {
		return syncCopyResult{}, err
	} else if copied > 0 {
		remaining, err := copyJournalFailures(journal, source, names)
		if err != nil {
			return syncCopyResult{}, err
		}
		if len(remaining) == 0 {
			return syncCopyResult{Copied: len(names)}, nil
		}
	}
	probeNames := journal + ".probe.names"
	if err := os.WriteFile(probeNames, []byte(names[0]+"\n"), 0o644); err != nil {
		return syncCopyResult{}, err
	}
	probeJournal := journal + ".probe"
	// A successful probe (or main transfer) is durable. Only failed probes
	// need another request, since an allowlist may have changed on resume.
	unprobed, err := copyJournalFailures(journal, source, names[:1])
	if err != nil {
		return syncCopyResult{}, err
	}
	if len(unprobed) > 0 {
		unprobed, err = copyJournalFailures(probeJournal, source, names[:1])
		if err != nil {
			return syncCopyResult{}, err
		}
	}
	probeWasNew := len(unprobed) > 0
	if probeWasNew {
		if err := os.Remove(probeJournal); err != nil && !errors.Is(err, os.ErrNotExist) {
			return syncCopyResult{}, err
		}
		if err := b.copyResuming(ctx, source, b.copyOptions(source, target, probeNames, probeJournal, 0)); err != nil {
			if ctx.Err() != nil {
				return syncCopyResult{}, ctx.Err()
			}
			var api *apiError
			if (errors.As(err, &api) && api.Status == http.StatusForbidden) || journalStatus(probeJournal, http.StatusForbidden) {
				return syncCopyResult{Forbidden: true}, nil
			}
			event("sync_copy_probe_failed", map[string]any{"level": "warn", "source": source, "error": err.Error()})
		}
	}
	// The probe already imported and verified this name. Credit it in the
	// immutable main journal, so the full copy never imports it a second time.
	probeFailed, err := copyJournalFailures(probeJournal, source, names[:1])
	if err != nil {
		return syncCopyResult{}, err
	}
	if len(probeFailed) == 0 {
		options := b.copyOptions(source, target, namesPath, journal, len(names))
		identity, err := copyIdentity(options)
		if err != nil {
			return syncCopyResult{}, err
		}
		j, err := openCopyJournal(journal, identity)
		if err != nil {
			return syncCopyResult{}, err
		}
		if !j.cover(source)(names[0]) {
			err = j.done("", names[0], names[0], 1, 0, 0)
			if committed, ok := ctx.Value(syncCopyProgressKey{}).(func(int)); err == nil && probeWasNew && ok {
				committed(1)
			}
		}
		if err == nil && progress != nil {
			progress(j.completedNames, !probeWasNew)
		}
		j.close()
		if err != nil {
			return syncCopyResult{}, err
		}
	}
	for attempt := 1; attempt <= b.o.copyAttempts; attempt++ {
		options := b.copyOptions(source, target, namesPath, journal, len(names))
		options.onCommitted, _ = ctx.Value(syncCopyProgressKey{}).(func(int))
		options.onProgress = progress
		err = b.copyResuming(ctx, source, options)
		if err == nil || ctx.Err() != nil {
			break
		}
		var skipped *copySkippedError
		if errors.As(err, &skipped) {
			// The engine has already retried individual failures once. Keep
			// its completed ranges and report the residual names immediately.
			event("sync_copy_skipped", map[string]any{"level": "warn", "source": source, "names": skipped.count, "error": err.Error()})
			break
		}
		event("sync_copy_retry", map[string]any{"level": "warn", "source": source, "attempt": attempt, "error": err.Error()})

		if attempt < b.o.copyAttempts {
			if err := sleepContext(ctx, time.Duration(attempt)*30*time.Second); err != nil {
				return syncCopyResult{}, err
			}
		}
	}
	if ctx.Err() != nil {
		return syncCopyResult{}, ctx.Err()
	}
	failed, err := copyJournalFailures(journal, source, names)
	if err != nil {
		return syncCopyResult{}, err
	}
	return syncCopyResult{Copied: len(names) - len(failed), Failed: failed}, nil
}

func journalStatus(path string, status int) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 256<<10), 4<<20)
	for scanner.Scan() {
		var row copyRow
		if json.Unmarshal(scanner.Bytes(), &row) == nil && row.Kind == "failed" && row.Status == status {
			return true
		}
	}
	return false
}

// copyJournalFailures returns the names not covered by a done range of the
// copy journal: failed names and names an aborted run never reached.
func copyJournalFailures(path, source string, names []string) ([]string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return names, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	j := &copyJournal{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 256<<10), 4<<20)
	for scanner.Scan() {
		var row copyRow
		if json.Unmarshal(scanner.Bytes(), &row) == nil && row.Kind == "done" {
			j.ranges = append(j.ranges, copyRange{Source: row.Source, First: row.First, Last: row.Last})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	cover := j.cover(source)
	var failed []string
	for _, n := range names { // names are byte-sorted (namesFile sorts)
		if !cover(n) {
			failed = append(failed, n)
		}
	}
	return failed, nil
}

func (b *syncLiveBackend) copyResuming(ctx context.Context, source string, options copyOptions) error {
	return b.wait(ctx, "copy", source, func() error { return b.copy(ctx, options) })
}
