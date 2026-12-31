// Package prometheus receives Prometheus remote-write requests.
package prometheus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"mime"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/golang/snappy"
)

const TenantHeader = "X-Scope-OrgID"
const defaultMaxMessageSize = 64 << 20

// Sink returns a rejection for invalid samples and an error for a failed
// durable commit. The sink owns the submitted batch for either outcome.
type Sink interface {
	AppendPrometheus(context.Context, string, []prom.WriteSeries) (rejected, err error)
}

type typedSink interface {
	AppendPrometheusTyped(context.Context, string, []prom.WriteSeries, publicprom.AuxiliaryBatch, time.Time) (rejected, err error)
}

type typedSinkFunc func(context.Context, string, []prom.WriteSeries, publicprom.AuxiliaryBatch, time.Time) (error, error)

func (f typedSinkFunc) AppendPrometheusTyped(ctx context.Context, tenant string, rows []prom.WriteSeries, aux publicprom.AuxiliaryBatch, now time.Time) (error, error) {
	return f(ctx, tenant, rows, aux, now)
}

// RulerGenerationOptions supplies bearer credentials dedicated to the ruler
// for each tenant. Presence of this table enables generation admission.
type RulerGenerationOptions struct {
	TokenFiles map[string]string `toml:"token-files"`
}

type Options struct {
	RulerGenerations    *RulerGenerationOptions `toml:"ruler-generations,omitempty"`
	OTLP                *OTLPOptions            `toml:"otlp,omitempty"`
	Listen              string                  `toml:"listen"`
	TenantHeader        string                  `toml:"tenant-header,omitempty"`
	TokenFiles          map[string]string       `toml:"token-files,omitempty"`
	MaxLabels           uint32                  `toml:"max-label-names-per-series,omitempty"`
	MaxExemplars        int                     `toml:"max-global-exemplars-per-user,omitempty"`
	Limits              *prom.WriteLimitPolicy  `toml:"-"`
	Metrics             *prommetrics.Owner      `toml:"-"`
	MaxMessageSize      uint32                  `toml:"max-message-size,omitempty"`
	MaxInflightRequests *int                    `toml:"max-inflight-requests,omitempty"`

	MaxInflightRequestBytes int64 `toml:"max-inflight-request-bytes,omitempty"`
}

// InflightRequestLimit returns the effective shared remote-write and OTLP limit.
func (options Options) InflightRequestLimit() (int, error) {
	if options.MaxInflightRequests == nil {
		return 32, nil
	}
	if *options.MaxInflightRequests <= 0 {
		return 0, errors.New("max-inflight-requests must be positive")
	}
	return *options.MaxInflightRequests, nil
}

// InflightRequestBytesLimit returns the shared byte limit. Zero disables it.
func (options Options) InflightRequestBytesLimit() (int64, error) {
	if options.MaxInflightRequestBytes < 0 {
		return 0, errors.New("max-inflight-request-bytes must be non-negative")
	}
	return options.MaxInflightRequestBytes, nil
}

type Receiver struct {
	sink        Sink
	metrics     *prommetrics.Owner
	rulerSink   rulerGenerationSink
	rulerTokens map[string][sha256.Size]byte
	now         func() time.Time
	header      string
	tokens      map[string][sha256.Size]byte
	maxSize     int64
	maxLabels   int
	limits      *prom.WriteLimitPolicy
	exemplars   bool
	buffers     chan *writeBuffer
	requests    chan struct{}

	maxInflightRequestBytes int64
	inflightRequestBytes    atomic.Int64

	listener net.Listener
	server   *http.Server
	mu       sync.RWMutex // Stop waits for admitted requests before closing the sink.
	stopped  bool
	stopOnce sync.Once
	done     chan struct{}
}

type writeBuffer struct {
	compressed bytes.Buffer
	raw        []byte
}

func New(options Options, sink Sink) (*Receiver, error) {
	if options.Listen == "" || sink == nil {
		return nil, errors.New("Prometheus listener and durable sink are required")
	}
	inflightLimit, err := options.InflightRequestLimit()
	if err != nil {
		return nil, err
	}
	inflightBytesLimit, err := options.InflightRequestBytesLimit()
	if err != nil {
		return nil, err
	}
	header := options.TenantHeader
	if header == "" {
		header = TenantHeader
	}
	for i := range len(header) {
		c := header[i]
		if !isASCIILetter(c) && (c < '0' || c > '9') && !strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			return nil, errors.New("invalid Prometheus tenant header")
		}
	}
	tokens, err := loadWriteTokens(options.TokenFiles)
	if err != nil {
		return nil, err
	}
	var rulerTokens map[string][sha256.Size]byte
	var rulerSink rulerGenerationSink
	if cfg := options.RulerGenerations; cfg != nil {
		if len(cfg.TokenFiles) == 0 {
			return nil, errors.New("ruler generations require dedicated bearer token files")
		}
		var ok bool
		rulerSink, ok = sink.(rulerGenerationSink)
		if !ok {
			return nil, errors.New("ruler generations require a generation-aware durable sink")
		}
		rulerTokens, err = loadWriteTokens(cfg.TokenFiles)
		if err != nil {
			return nil, err
		}
		ordinary := make(map[[sha256.Size]byte]bool, len(tokens))
		for _, token := range tokens {
			ordinary[token] = true
		}
		for _, token := range rulerTokens {
			if ordinary[token] {
				return nil, errors.New("ruler and ordinary write bearer tokens must be distinct")
			}
		}
	}

	var otlp *otlpSettings
	var otlpSink typedSink
	if options.OTLP != nil && options.OTLP.Enabled {
		settings, err := options.OTLP.settings(options.MaxMessageSize)
		if err != nil {
			return nil, err
		}
		var ok bool
		otlpSink, ok = sink.(typedSink)
		if !ok {
			return nil, errors.New("OTLP requires a typed durable Prometheus sink")
		}
		if source, ok := sink.(interface {
			AppendPrometheusOTLP(context.Context, string, []prom.WriteSeries, publicprom.AuxiliaryBatch, time.Time) (error, error)
		}); ok {
			otlpSink = typedSinkFunc(source.AppendPrometheusOTLP)
		}
		otlp = &settings
	}

	listener, err := net.Listen("tcp", options.Listen)
	if err != nil {
		return nil, err
	}
	maxSize := int64(options.MaxMessageSize)
	if maxSize == 0 {
		maxSize = defaultMaxMessageSize
	}
	maxLabels := int(options.MaxLabels)
	if maxLabels == 0 {
		maxLabels = 30
	}
	rcv := &Receiver{
		sink: sink, metrics: options.Metrics, now: time.Now, header: header, tokens: tokens, maxSize: maxSize, maxLabels: maxLabels, limits: options.Limits, exemplars: options.MaxExemplars > 0,
		buffers: make(chan *writeBuffer, 8), requests: make(chan struct{}, inflightLimit),
		maxInflightRequestBytes: inflightBytesLimit,
		listener:                listener, done: make(chan struct{}),
		rulerSink: rulerSink, rulerTokens: rulerTokens,
	}
	options.Metrics.SetInflightRequestLimit(inflightLimit)
	options.Metrics.SetInflightRequestBytes(inflightBytesLimit, &rcv.inflightRequestBytes)
	mux := http.NewServeMux()
	write := rcv.observeWrite(prommetrics.RemoteWrite, rcv.ServeHTTP)
	mux.HandleFunc("POST /api/v1/push", write)
	mux.HandleFunc("POST /api/v1/write", write)
	if otlp != nil {
		mux.HandleFunc("/otlp/v1/metrics", rcv.observeWrite(prommetrics.OTLP, rcv.otlpHandler(*otlp, otlpSink)))
	}
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ready\n")
	})
	rcv.server = &http.Server{
		Handler: mux, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second,
		IdleTimeout: time.Minute, MaxHeaderBytes: 1 << 20,
	}
	go func() {
		defer close(rcv.done)
		_ = rcv.server.Serve(listener)
	}()
	return rcv, nil
}

func loadWriteTokens(files map[string]string) (map[string][sha256.Size]byte, error) {
	tokens := make(map[string][sha256.Size]byte, len(files))
	for tenant, path := range files {
		if err := validateTenant(tenant); err != nil {
			return nil, err
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open Prometheus bearer token for tenant %q: %w", tenant, err)
		}
		data, err := io.ReadAll(io.LimitReader(f, 4097))
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, fmt.Errorf("read Prometheus bearer token for tenant %q: %w", tenant, err)
		}
		token := strings.TrimSpace(string(data))
		if len(data) > 4096 || token == "" || strings.ContainsAny(token, " \t\r\n") {
			return nil, fmt.Errorf("invalid Prometheus bearer token for tenant %q", tenant)
		}
		tokens[tenant] = sha256.Sum256([]byte(token))
	}
	return tokens, nil
}

func (rcv *Receiver) Addr() net.Addr { return rcv.listener.Addr() }

func (rcv *Receiver) Stop() {
	rcv.stopOnce.Do(func() {
		// Interrupt incomplete uploads before waiting for handlers. A handler
		// that has submitted a group waits for its durability result.
		_ = rcv.listener.Close()
		_ = rcv.server.Close()
		rcv.mu.Lock()
		rcv.stopped = true
		rcv.mu.Unlock()
		<-rcv.done
	})
}

func (rcv *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rcv.mu.RLock()
	defer rcv.mu.RUnlock()
	if rcv.stopped {
		http.Error(w, "durable write unavailable", http.StatusServiceUnavailable)
		return
	}
	tenant, status, err := rcv.writeTenant(r)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	var stamp *rulergen.Stamp
	if rcv.rulerSink != nil {
		var ok bool
		stamp, ok = rcv.rulerStamp(w, r, tenant)
		if !ok {
			return
		}
	}
	if stamp == nil && rcv.requiresWriteToken(tenant) && !rcv.authorized(tenant, r.Header.Values("Authorization")) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "invalid bearer token", http.StatusUnauthorized)
		return
	}
	typed, rich := rcv.sink.(typedSink)
	var rw2 bool
	var versionErr error
	if rich {
		rw2, versionErr = writeVersion(r.Header.Get("Content-Type"))
		if stamp != nil && (rw2 || versionErr != nil) {
			http.Error(w, "ruler generations require remote-write 1.0", http.StatusUnsupportedMediaType)
			return
		}
		if versionErr != nil {
			// Mimir 3.0.1 writes a 400, then continues with the RW1 decoder.
			http.Error(w, versionErr.Error(), http.StatusBadRequest)
		}
	}
	if header := r.Header.Get("Content-Type"); !rw2 && versionErr == nil && header != "" {
		media, params, err := mime.ParseMediaType(header)
		if err != nil || media != "application/x-protobuf" || params["proto"] != "" && params["proto"] != "prometheus.WriteRequest" {
			http.Error(w, "expected Prometheus remote-write 1.0 protobuf", http.StatusUnsupportedMediaType)
			return
		}
	}
	if encoding := r.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "snappy") {
		http.Error(w, "expected snappy block compression", http.StatusUnsupportedMediaType)
		return
	}

	tooLarge := func() { http.Error(w, "remote-write request too large", http.StatusRequestEntityTooLarge) }
	if r.ContentLength > rcv.maxSize {
		tooLarge()
		return
	}
	select {
	case rcv.requests <- struct{}{}:
		defer func() { <-rcv.requests }()
	default:
		if rw2 {
			writeCounts{}.setHeaders(w.Header())
		}
		http.Error(w, rcv.inflightRequestsRejection(w, r).Error(), http.StatusInternalServerError)
		return
	}
	rejectBytes := func() {
		http.Error(w, rcv.inflightBytesRejection(w, r).Error(), http.StatusInternalServerError)
	}
	bodyBytes, ok := rcv.reserveRequestBody(r.ContentLength)
	if !ok {
		rejectBytes()
		return
	}
	defer bodyBytes.release()

	var buffer *writeBuffer
	select {
	case buffer = <-rcv.buffers:
	default:
		buffer = new(writeBuffer)
	}
	buffer.compressed.Reset()
	defer func() {
		if buffer.compressed.Cap() <= 1<<20 && cap(buffer.raw) <= 4<<20 {
			select {
			case rcv.buffers <- buffer:
			default:
			}
		}
	}()
	wire := bodyBytes.reader(r.Body, max(r.ContentLength, 0))
	if _, err := buffer.compressed.ReadFrom(io.LimitReader(wire, rcv.maxSize+1)); err != nil {
		if errors.Is(err, errInflightRequestBytes) {
			rejectBytes()
		} else {
			http.Error(w, "read: "+err.Error(), http.StatusBadRequest)
		}
		return
	}
	payload := buffer.compressed.Bytes()
	if int64(len(payload)) > rcv.maxSize {
		tooLarge()
		return
	}
	size, err := snappy.DecodedLen(payload)
	if err != nil {
		http.Error(w, "getting snappy decoded length: "+err.Error(), http.StatusBadRequest)
		return
	}
	if int64(size) > rcv.maxSize {
		tooLarge()
		return
	}
	if !bodyBytes.reserve(int64(size)) {
		rejectBytes()
		return
	}
	buffer.raw, err = snappy.Decode(buffer.raw[:cap(buffer.raw)], payload)
	if err != nil {
		http.Error(w, "decompress snappy: "+err.Error(), http.StatusBadRequest)
		return
	}
	collector := newWriteCollector(tenant, rcv.now(), rcv.maxLabels, false, rcv.limits.Snapshot().ForTenant(tenant))
	collector.metrics, collector.route = rcv.metrics, prommetrics.RemoteWrite
	if stamp != nil {
		excludeWriteSLI(w)
		rcv.writeRuler(w, r, *stamp, buffer.raw, collector)
		return
	}
	if rw2 {
		var aux publicprom.AuxiliaryBatch
		counts, err := decodeWriteV2(buffer.raw, &collector, &aux, rcv.exemplars)
		if errors.Is(err, errEmptyWriteV2) {
			// A decoded empty RW2 request aborts the pinned Mimir response.
			panic(http.ErrAbortHandler)
		}
		counts.setHeaders(w.Header())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var rejected error
		if len(collector.batch) != 0 || !aux.Empty() {
			rejected, err = typed.AppendPrometheusTyped(r.Context(), tenant, collector.batch, aux, collector.now)
		}
		writeResult(w, r, collector.rejected, rejected, err)
		return
	}
	err = collector.decodeFloats(buffer.raw, rich, rcv.exemplars)
	if rich && errors.Is(err, errTypedWrite) {
		collector.batch, collector.rejected, collector.rule = nil, nil, false
		var aux publicprom.AuxiliaryBatch
		if err := decodeTypedWriteV1(buffer.raw, &collector, &aux, rcv.exemplars); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var rejected, err error
		if collector.rule {
			excludeWriteSLI(w)
		}
		if len(collector.batch) != 0 || !aux.Empty() {
			rejected, err = appendWriteV1(r.Context(), typed, collector, aux)
		}
		writeResult(w, r, collector.rejected, rejected, err)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if collector.rule {
		excludeWriteSLI(w)
	}
	var rejected, commitErr error
	if len(collector.batch) != 0 {
		if rich {
			rejected, commitErr = appendWriteV1(r.Context(), typed, collector, publicprom.AuxiliaryBatch{})
		} else {
			rejected, commitErr = rcv.sink.AppendPrometheus(r.Context(), tenant, collector.batch)
		}
	}
	writeResult(w, r, collector.rejected, rejected, commitErr)
}

func appendWriteV1(ctx context.Context, sink typedSink, req writeSeriesCollector, aux publicprom.AuxiliaryBatch) (error, error) {
	if req.rule {
		if rules, ok := sink.(interface {
			AppendPrometheusRules(context.Context, string, []prom.WriteSeries, publicprom.AuxiliaryBatch, time.Time) (error, error)
		}); ok {
			return rules.AppendPrometheusRules(ctx, req.tenant, req.batch, aux, req.now)
		}
	}
	return sink.AppendPrometheusTyped(ctx, req.tenant, req.batch, aux, req.now)
}

// Mimir returns this response when no durable ingester is available.
const writeOwnerUnavailable = "send data to ingesters: DoBatch: InstancesCount <= 0"

func writeResult(w http.ResponseWriter, r *http.Request, invalid, rejected, err error) {
	if errors.Is(err, prom.ErrWriteOwnerUnavailable) {
		w.Header().Set("Retry-After", retryAfter(r.Header.Get("Retry-Attempt")))
		http.Error(w, writeOwnerUnavailable, http.StatusInternalServerError)
		return
	}
	if err != nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "durable write unavailable", http.StatusServiceUnavailable)
		return
	}
	var rateErr *prom.WriteRateError
	if rejected != nil && errors.As(rejected, &rateErr) {
		w.Header().Set("Retry-After", retryAfter(r.Header.Get("Retry-Attempt")))
		for _, kind := range []string{"Samples", "Histograms", "Exemplars"} {
			header := "X-Prometheus-Remote-Write-" + kind + "-Written"
			if w.Header().Get(header) != "" {
				w.Header().Set(header, "0")
			}
		}
		http.Error(w, rejected.Error(), http.StatusTooManyRequests)
		return
	}
	var ingester interface{ PromIngesterError() }
	if invalid != nil && !errors.As(rejected, &ingester) {
		rejected = invalid
	}
	if rejected != nil {
		http.Error(w, rejected.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (rcv *Receiver) authorized(tenant string, values []string) bool {
	expected, ok := rcv.tokens[tenant]
	return matchWriteToken(expected, values) && ok
}

func matchWriteToken(expected [sha256.Size]byte, values []string) bool {
	if len(values) != 1 {
		return false
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" {
		return false
	}
	actual := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(expected[:], actual[:]) == 1
}

var errInflightRequests = errors.New("the write request has been rejected because the distributor exceeded the allowed number of inflight push requests (err-mimir-distributor-max-inflight-push-requests). To adjust the related limit, configure -distributor.instance-limits.max-inflight-push-requests, or contact your service administrator.")

func (rcv *Receiver) inflightRequestsRejection(w http.ResponseWriter, r *http.Request) error {
	rcv.metrics.RejectInflightRequests()
	w.Header().Set("Retry-After", retryAfter(r.Header.Get("Retry-Attempt")))
	return errInflightRequests
}

func retryAfter(attempt string) string {
	n, err := strconv.Atoi(attempt)
	if err != nil || n < 1 {
		n = 1
	}
	delay := 6 << min(n-1, 4)
	jitter := delay / 2
	return strconv.Itoa(min(96, max(6, delay+rand.IntN(2*jitter+1)-jitter)))
}
