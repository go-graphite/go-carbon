/*
 * Copyright 2013-2016 Fabian Groffen, Damian Gryski, Vladimir Smirnov
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package carbonserver

import (
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	_ "net/http/pprof" // skipcq: GO-S2108
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2read"

	prom "github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"go.uber.org/zap"

	"github.com/NYTimes/gziphandler"
	"github.com/dgryski/go-expirecache"
	"github.com/dgryski/go-trigram"
	"github.com/dgryski/httputil"
	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/helper/grpcutil"
	"github.com/go-graphite/go-carbon/helper/stat"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/hostcapacity"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/whisperpath"
	"github.com/go-graphite/go-carbon/points"
	promapi "github.com/go-graphite/go-carbon/prom"
	whisper "github.com/go-graphite/go-whisper"
	grpcv2 "github.com/go-graphite/protocol/carbonapi_v2_grpc"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	"github.com/lomik/zapwriter"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

type metricStruct struct {
	RenderRequests                       uint64
	NotFound                             uint64
	FindRequests                         uint64
	FindZero                             uint64
	InfoRequests                         uint64
	ListRequests                         uint64
	NamespaceHashesRequests              uint64
	ListQueryRequests                    uint64
	DetailsRequests                      uint64
	CacheHit                             uint64
	CacheMiss                            uint64
	SnapshotAdmissionMemoHit             uint64
	SnapshotAdmissionMemoMiss            uint64
	CacheRequestsTotal                   uint64
	CacheWorkTimeNS                      uint64
	CacheWaitTimeFetchNS                 uint64
	DiskWaitTimeNS                       uint64
	DiskRequests                         uint64
	PointsReturned                       uint64
	MetricsReturned                      uint64
	MetricsKnown                         uint64
	OOOFiles                             uint64
	OOOPhysicalBytes                     uint64
	LockFiles                            uint64
	UnexpectedWhisperFiles               uint64
	FileScanTimeNS                       uint64
	IndexBuildTimeNS                     uint64
	RealtimeIndexDropped                 uint64
	MetricStoreIndexUpdateErrors         uint64
	MetricStoreIndexUnindexableNames     uint64
	MetricsFetched                       uint64
	ThrottledCreates                     uint64
	MaxCreatesPerSecond                  uint64
	FetchSize                            uint64
	QueryCacheRawBytes                   uint64
	QueryCacheStoredBytes                uint64
	QueryCacheHit                        uint64
	QueryCacheMiss                       uint64
	RangeCacheHit                        uint64
	RangeCacheMiss                       uint64
	RangeCacheValues                     uint64
	FindCacheHit                         uint64
	FindCacheMiss                        uint64
	findMetricsFoundWithoutResponseCache uint64
	findExpandedGlobsCachedHit           uint64
	findExpandedGlobsCacheMiss           uint64
	renderExpandedGlobsCacheHit          uint64
	renderExpandedGlobsCacheMiss         uint64
	TrieNodes                            uint64
	TrieFiles                            uint64
	TrieDirs                             uint64
	TrieCountNodesTimeNs                 uint64
	QuotaApplyTimeNs                     uint64
	UsageRefreshTimeNs                   uint64

	InflightRequests        uint64
	RejectedTooManyRequests uint64
}

type requestsTimes struct {
	sync.RWMutex
	list []int64
}

const (
	QueryIsPending uint64 = 1 << iota
	DataIsAvailable
)

type QueryItem struct {
	discoveryVersion int64
	Data             atomic.Value
	Flags            uint64 // DataIsAvailable or QueryIsPending
	// QueryFinished is closed when the pending query stores or aborts. mu
	// guards it together with the Flags transitions, so a waiter always waits
	// on the channel of the query it saw pending.
	QueryFinished chan struct{}
	mu            sync.Mutex
}

// TODO merge with globs struct
type ExpandedGlobResponse struct {
	Name      string
	Files     []string
	Leafs     []bool
	TrieNodes []*trieNode
	Lookups   uint32
	Err       error
}

var statusCodes = map[string][]uint64{
	"combined":     make([]uint64, 5),
	"find":         make([]uint64, 5),
	"list":         make([]uint64, 5),
	"render":       make([]uint64, 5),
	"details":      make([]uint64, 5),
	"info":         make([]uint64, 5),
	"capabilities": make([]uint64, 5),
}

// configRetriever reports the storage settings a new series for a metric is
// created with (storage-schemas.conf and storage-aggregation.conf).
type configRetriever interface {
	// MetricRetentions returns the matching schema's archives, finest first.
	MetricRetentions(string) (whisper.Retentions, bool)
	// MetricAggrConf returns the matching aggregation method and xFilesFactor.
	MetricAggrConf(string) (whisper.AggregationMethod, float64, bool)
}

type responseWriterWithStatus struct {
	http.ResponseWriter
	statusCode int
}

func (rw responseWriterWithStatus) statusCodeMajor() int {
	return rw.statusCode/100 - 1
}

func newResponseWriterWithStatus(w http.ResponseWriter) *responseWriterWithStatus {
	return &responseWriterWithStatus{
		w,
		http.StatusOK,
	}
}

func (w *responseWriterWithStatus) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *responseWriterWithStatus) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (q *QueryItem) FetchOrLock() (interface{}, bool) {
	d := q.Data.Load()
	if d != nil {
		return d, true
	}

	q.mu.Lock()
	if atomic.CompareAndSwapUint64(&q.Flags, 0, QueryIsPending) {
		// We are the leader now and will be fetching the data
		q.mu.Unlock()
		return nil, false
	}
	finished := q.QueryFinished
	q.mu.Unlock()

	// TODO: Add timeout support
	<-finished

	return q.Data.Load(), true
}

// StoreAbort wakes the requests waiting for the pending query without a
// result and lets the next request run the query again.
func (q *QueryItem) StoreAbort() {
	q.mu.Lock()
	finished := q.QueryFinished
	q.QueryFinished = make(chan struct{})
	atomic.StoreUint64(&q.Flags, 0)
	q.mu.Unlock()
	close(finished)
}

func (q *QueryItem) StoreAndUnlock(data interface{}) {
	q.Data.Store(data)
	q.mu.Lock()
	finished := q.QueryFinished
	atomic.StoreUint64(&q.Flags, DataIsAvailable)
	q.mu.Unlock()
	close(finished)
}

type expireCache struct {
	ec *expirecache.Cache
	// sizes sizes new entries: they are added before their value exists.
	sizes *cacheEntrySizes
}

// newExpireCache returns a cache holding up to sizeMB megabytes, or any amount
// when sizeMB is 0.
func newExpireCache(sizeMB int) expireCache {
	return expireCache{ec: expirecache.New(uint64(max(sizeMB, 0)) << 20), sizes: &cacheEntrySizes{}}
}

// cacheEntrySizes averages the sizes of the entries a cache stored.
type cacheEntrySizes struct {
	bytes   atomic.Uint64
	entries atomic.Uint64
}

func (s *cacheEntrySizes) add(size int) {
	if s != nil {
		s.bytes.Add(uint64(size))
		s.entries.Add(1)
	}
}

func (s *cacheEntrySizes) average() uint64 {
	if s == nil {
		return 0
	}
	if n := s.entries.Load(); n > 0 {
		return s.bytes.Load() / n
	}
	return 0
}

func (q *expireCache) getQueryItem(k string, size uint64, expire int32, versions ...int64) *QueryItem {
	var version int64
	if len(versions) > 0 {
		version = versions[0]
	}
	empty := &QueryItem{QueryFinished: make(chan struct{}), discoveryVersion: version}
	item := q.ec.GetOrSet(k, empty, size, expire).(*QueryItem)
	if item.discoveryVersion != version {
		q.ec.Set(k, empty, size, expire)
		return empty
	}
	return item
}

type CarbonserverListener struct {
	nativeArchive      *nativeArchiveReader
	indexStopOnce      sync.Once
	indexPaused        atomic.Bool
	startupScanGate    <-chan struct{}
	promRangePublicKey string
	grpcv2.UnimplementedCarbonV2Server
	helper.Stoppable
	cacheGet          func(key string) []points.Point
	readTimeout       time.Duration
	idleTimeout       time.Duration
	writeTimeout      time.Duration
	requestTimeout    time.Duration
	whisperData       string
	buckets           int
	maxGlobs          int
	emptyResultOk     bool
	doNotLog404s      bool
	failOnMaxGlobs    bool
	percentiles       []int
	scanFrequency     time.Duration
	scanTicker        *time.Ticker
	forceScanChan     chan struct{}
	indexWarmupDone   chan struct{}
	quotaIndexReady   chan struct{}
	quotaIndexOnce    sync.Once
	indexWarmupOnce   sync.Once
	indexWorkers      sync.WaitGroup
	stopOnce          sync.Once
	metricsAsCounters bool
	tcpListener       *net.TCPListener
	inheritListener   func(*net.TCPAddr) (net.Listener, func() error, error)
	stoppedAccepting  atomic.Bool
	connStates        sync.Map // net.Conn -> http.ConnState, while open
	grpcListener      *net.TCPListener
	promParts         *prompart.Reader
	promHistory       *prompart.HistoryReader
	promRangeKey      ed25519.PrivateKey
	promQueryLimits   promwire.QueryLimitPolicy
	promSelectMemory  *selectmem.Budget
	promCloseErr      error
	httpServer        *http.Server
	grpcServer        *grpc.Server
	serverWG          sync.WaitGroup
	logger            *zap.Logger
	accessLogger      *zap.Logger
	internalStatsDir  string
	flock             bool
	compressed        bool
	removeEmptyFile   bool

	promAuxiliaryEnabled bool
	promAuxiliaryReader  promAuxiliaryReader
	promOwnerAccounting  promOwnerAccounting

	capacityReadLatency *hostcapacity.Latency

	maxMetricsGlobbed      int
	maxMetricsRendered     int
	maxFetchDataGoroutines int

	queryCacheEnabled          bool
	queryCacheCanonicalKeys    atomic.Bool
	queryRangeCache            atomic.Pointer[renderRangeCache]
	streamingQueryCacheEnabled bool
	queryCacheSizeMB           int
	queryCacheGzip             bool
	queryCache                 expireCache
	findCacheEnabled           bool
	findCacheSizeMB            int
	findCache                  expireCache
	globCacheEnabled           bool
	globCacheSizeMB            int
	globCache                  expireCache
	discoveryCacheTTLs         []discoveryCacheTTLRule
	discoveryChanges           [257]atomic.Int64
	trigramIndex               bool
	trieIndex                  bool
	concurrentIndex            bool

	fileListCacheVersion FLCVersion
	fileListCache        string
	scanWorkers          int

	realtimeIndex   int
	newMetricsQueue *helper.MetricQueue

	v2Admin      http.Handler
	v2Reader     *v2read.Reader
	v2Union      bool
	v2Catalog    atomic.Pointer[v2CatalogBinding]
	fileIdx      atomic.Value
	fileIdxMutex sync.Mutex
	// Serializes index writers; readers use atomic trie links and publication.
	metricStoreRefreshMu sync.Mutex // serialize rebuilds while their I/O releases the writer lock
	metricStoreIndexMu   sync.Mutex
	realtimeScan         *fileListUpdate
	realtimeNext         *trieIndex
	realtimePath         []byte
	metricStoreIndex     *store.Store
	metricStoreCursor    uint64
	checkpointMu         sync.Mutex
	checkpointIndex      *fileIndex
	sharedRequestMu      sync.RWMutex
	sharedStoreStopped   bool

	// Prefixes requested from /metrics/namespace-hashes/, prewarmed per snapshot.
	namespaceHashPrefixes sync.Map

	metrics       *metricStruct
	requestsTimes requestsTimes
	exitChan      chan struct{}
	timeBuckets   []uint64

	cacheGetRecentMetrics func() []map[string]struct{}
	whisperGetConfig      configRetriever
	metricStoreMu         sync.RWMutex
	metricStore           *store.Store
	metricStoreFileIndex  bool
	legacyWhisperDisabled atomic.Bool
	legacyWhisperMu       sync.RWMutex
	incrementalIndexDir   string

	prometheus prometheus

	db *leveldb.DB

	quotas                    atomic.Value // []*Quota; immutable after publication
	quotaReload               chan struct{}
	estimateSize              func(metric string) (logicalSize, physicalSize, dataPoints int64)
	quotaAndUsageMetrics      chan []points.Points
	quotaUsageReportFrequency time.Duration
	maxCreatesPerSecond       int

	interfalInfoCallbacks map[string]func() map[string]interface{}

	// resource control
	MaxInflightRequests          uint64 // TODO: to deprecate
	NoServiceWhenIndexIsNotReady bool
	apiPerPathRatelimiter        map[string]*ApiPerPathRatelimiter
	globQueryRateLimiters        []*GlobQueryRateLimiter

	renderTraceLoggingEnabled bool
}

type prometheus struct {
	enabled bool

	requests *prom.CounterVec
	request  func(string, int)

	durations prom.Histogram
	duration  func(time.Duration)

	cacheRequests *prom.CounterVec
	cacheRequest  func(string, bool)

	cacheDurations *prom.HistogramVec
	cacheDuration  func(string, time.Duration)

	diskRequests                     prom.Counter
	diskRequest                      func()
	cancelledRequests                prom.Counter
	cancelledRequest                 func()
	timeoutRequests                  prom.Counter
	timeoutRequest                   func()
	diskWaitDurations                prom.Histogram
	diskWaitDuration                 func(time.Duration)
	metricStoreIndexRebuilds         prom.Counter
	metricStoreIndexRebuildDurations prom.Histogram
	metricStoreIndexUpdateErrors     prom.Counter
	unexpectedWhisperFiles           prom.Counter
	metricStoreIndexUnindexable      prom.Gauge

	returnedMetrics prom.Counter
	returnedMetric  func()
	returnedPoints  prom.Counter
	returnedPoint   func(int)
}

func (c *CarbonserverListener) InitPrometheus(reg prom.Registerer) {
	c.prometheus = prometheus{
		enabled: true,

		requests: prom.NewCounterVec(
			prom.CounterOpts{
				Name: "http_requests_total",
				Help: "How many HTTP requests processed, partitioned by status code and handler",
			},
			[]string{"code", "handler"},
		),

		cacheRequests: prom.NewCounterVec(
			prom.CounterOpts{
				Name: "cache_requests_total",
				Help: "Cache counts, partitioned by type and hit/miss",
			},
			[]string{"type", "hit"},
		),

		durations: prom.NewHistogram(
			prom.HistogramOpts{
				Name:    "http_request_duration_seconds_exp",
				Help:    "Duration of HTTP requests (exponential buckets)",
				Buckets: prom.ExponentialBuckets(time.Millisecond.Seconds(), 2.0, 20),
			},
		),

		cacheDurations: prom.NewHistogramVec(
			prom.HistogramOpts{
				Name:    "cache_duration_seconds_exp",
				Help:    "Time spent in cache (exponential buckets)",
				Buckets: prom.ExponentialBuckets(time.Millisecond.Seconds(), 2.0, 20),
			},
			[]string{"type"},
		),

		diskRequests: prom.NewCounter(prom.CounterOpts{
			Name: "disk_requests_total",
			Help: "Number of times disk has been hit",
		}),
		cancelledRequests: prom.NewCounter(prom.CounterOpts{
			Name: "cancelled_requests_total",
			Help: "Number of times a request has been cancelled",
		}),
		timeoutRequests: prom.NewCounter(prom.CounterOpts{
			Name: "timeout_requests_total",
			Help: "Number of times a request has been timeout",
		}),
		diskWaitDurations: prom.NewHistogram(
			prom.HistogramOpts{
				Name:    "disk_wait_seconds_exp",
				Help:    "Duration of disk wait times (exponential buckets)",
				Buckets: prom.ExponentialBuckets(time.Millisecond.Seconds(), 2.0, 20),
			},
		),

		returnedMetrics: prom.NewCounter(prom.CounterOpts{
			Name: "returned_metrics_total",
			Help: "Number of metrics returned",
		}),
		returnedPoints: prom.NewCounter(prom.CounterOpts{
			Name: "returned_points_total",
			Help: "Number of points returned",
		}),
		metricStoreIndexRebuilds: prom.NewCounter(prom.CounterOpts{
			Name: "metric_store_index_rebuilds_total",
			Help: "Full shared-store discovery index rebuild attempts, including failures; incremental updates are excluded.",
		}),
		metricStoreIndexRebuildDurations: prom.NewHistogram(prom.HistogramOpts{
			Name:    "metric_store_index_rebuild_duration_seconds",
			Help:    "Wall time of completed full shared-store discovery index rebuild attempts, including failures.",
			Buckets: prom.ExponentialBuckets(0.001, 4, 12),
		}),
		metricStoreIndexUpdateErrors: prom.NewCounter(prom.CounterOpts{
			Name: "metric_store_index_update_errors_total",
			Help: "Failed shared-store discovery index updates, excluding cancellation by shutdown.",
		}),
		unexpectedWhisperFiles: prom.NewCounter(prom.CounterOpts{
			Name: "unexpected_whisper_files_total", Help: "Whisper source files discovered after terminal source completion; these files are refused.",
		}),
		metricStoreIndexUnindexable: prom.NewGauge(prom.GaugeOpts{
			Name: "metric_store_index_unindexable_names",
			Help: "Shared-store names the last full discovery index rebuild skipped because the index cannot hold them (path too long, NUL or trailing dot).",
		}),
	}

	c.prometheus.request = func(endpoint string, code int) {
		c.prometheus.requests.WithLabelValues(strconv.Itoa(code), endpoint).Inc()
	}

	c.prometheus.cacheRequest = func(kind string, hit bool) {
		c.prometheus.cacheRequests.WithLabelValues(kind, strconv.FormatBool(hit)).Inc()
	}

	c.prometheus.duration = func(t time.Duration) {
		c.prometheus.durations.Observe(t.Seconds())
	}

	c.prometheus.cacheDuration = func(kind string, t time.Duration) {
		c.prometheus.cacheDurations.WithLabelValues(kind).Observe(t.Seconds())
	}

	c.prometheus.diskRequest = func() {
		c.prometheus.diskRequests.Inc()
	}

	c.prometheus.cancelledRequest = func() {
		c.prometheus.cancelledRequests.Inc()
	}

	c.prometheus.timeoutRequest = func() {
		c.prometheus.timeoutRequests.Inc()
	}

	c.prometheus.diskWaitDuration = func(t time.Duration) {
		c.prometheus.diskWaitDurations.Observe(t.Seconds())
	}

	c.prometheus.returnedMetric = func() {
		c.prometheus.returnedMetrics.Inc()
	}

	c.prometheus.returnedPoint = func(i int) {
		c.prometheus.returnedPoints.Add(float64(i))
	}

	reg.MustRegister(c.prometheus.requests)
	reg.MustRegister(c.prometheus.cacheRequests)
	reg.MustRegister(c.prometheus.cancelledRequests)
	reg.MustRegister(c.prometheus.timeoutRequests)
	reg.MustRegister(c.prometheus.durations)
	reg.MustRegister(c.prometheus.diskRequests)
	reg.MustRegister(c.prometheus.diskWaitDurations)
	reg.MustRegister(c.prometheus.returnedMetrics)
	reg.MustRegister(c.prometheus.returnedPoints)
	reg.MustRegister(c.prometheus.metricStoreIndexRebuilds)
	reg.MustRegister(c.prometheus.metricStoreIndexRebuildDurations)
	reg.MustRegister(c.prometheus.metricStoreIndexUpdateErrors)
	reg.MustRegister(c.prometheus.unexpectedWhisperFiles)
	reg.MustRegister(c.prometheus.metricStoreIndexUnindexable)
}

type metricDetailsFlat struct {
	*protov3.MetricDetails
	Name string
}

type jsonMetricDetailsResponse struct {
	Metrics    []metricDetailsFlat
	FreeSpace  uint64
	TotalSpace uint64
}

type fileIndex struct {
	typ int //nolint:unused //skipcq: SCC-U1000

	idx   trigram.Index
	files []string

	trieIdx *trieIndex

	details     map[string]*protov3.MetricDetails
	accessTimes map[string]int64
	freeSpace   uint64
	totalSpace  uint64
}

func NewCarbonserverListener(cacheGetFunc func(key string) []points.Point) *CarbonserverListener {
	return &CarbonserverListener{
		// Config variables
		metrics:           &metricStruct{},
		quotaIndexReady:   make(chan struct{}),
		exitChan:          make(chan struct{}),
		metricsAsCounters: false,
		cacheGet:          cacheGetFunc,
		logger:            zapwriter.Logger("carbonserver"),
		accessLogger:      zapwriter.Logger("access"),
		findCache:         newExpireCache(0),
		globCache:         newExpireCache(0),
		trigramIndex:      true,
		percentiles:       []int{100, 99, 98, 95, 75, 50},
		prometheus: prometheus{
			request:          func(string, int) {},
			duration:         func(time.Duration) {},
			cacheRequest:     func(string, bool) {},
			cacheDuration:    func(string, time.Duration) {},
			diskRequest:      func() {},
			cancelledRequest: func() {},
			timeoutRequest:   func() {},
			diskWaitDuration: func(time.Duration) {},
			returnedMetric:   func() {},
			returnedPoint:    func(int) {},
		},
		quotaAndUsageMetrics:  make(chan []points.Points, 1),
		quotaReload:           make(chan struct{}, 1),
		apiPerPathRatelimiter: map[string]*ApiPerPathRatelimiter{},
		fileListCacheVersion:  FLCVersion1,
	}
}

func (listener *CarbonserverListener) SetWhisperData(whisperData string) {
	listener.whisperData = strings.TrimRight(whisperData, "/")
}

// SetMetricStore makes carbonserver read metric data and its catalog from an
// embedded shared Whisper store. The caller owns the store lifecycle.
func (listener *CarbonserverListener) SetMetricStore(metricStore *store.Store) {
	listener.metricStoreMu.Lock()
	listener.metricStore = metricStore
	listener.metricStoreMu.Unlock()
	listener.sharedRequestMu.Lock()
	listener.sharedStoreStopped = false
	listener.sharedRequestMu.Unlock()
}

func (listener *CarbonserverListener) getMetricStore() *store.Store {
	listener.metricStoreMu.RLock()
	defer listener.metricStoreMu.RUnlock()
	return listener.metricStore
}

// SetMetricStoreFileIndex preserves the original file index while an exact
// canary mirrors originals or conversion still has unowned source files.
// Metric values and metadata continue to use the shared store.
func (listener *CarbonserverListener) SetMetricStoreFileIndex(enabled bool) {
	listener.metricStoreMu.Lock()
	listener.metricStoreFileIndex = enabled
	listener.metricStoreMu.Unlock()
}

// UseMirroredFilesForHandoff drains shared-store requests before switching
// subsequent requests to the continuously updated original files. The caller
// must stop persistence first and retain the original file index and cache.
// The shared database can then close while reads and diverted input stay live.
func (listener *CarbonserverListener) UseMirroredFilesForHandoff() error {
	listener.sharedRequestMu.Lock()
	defer listener.sharedRequestMu.Unlock()
	listener.metricStoreMu.Lock()
	defer listener.metricStoreMu.Unlock()
	if !listener.metricStoreFileIndex || listener.metricStore != nil && listener.metricStore.IncrementalSource() != "" {
		return errors.New("shared-store handoff requires a continuously updated rollback mirror")
	}
	listener.metricStore = nil
	return nil
}

func (listener *CarbonserverListener) getMetricIndexStore() *store.Store {
	listener.metricStoreMu.RLock()
	defer listener.metricStoreMu.RUnlock()
	if listener.metricStoreFileIndex {
		return nil
	}
	return listener.metricStore
}

// beginSharedStoreRequest keeps a shared-store request alive through its
// storage read, or rejects one that races listener shutdown.
func (listener *CarbonserverListener) beginSharedStoreRequest() (accepted, locked bool) {
	if listener.getMetricStore() == nil {
		return true, false
	}
	listener.sharedRequestMu.RLock()
	if listener.sharedStoreStopped {
		listener.sharedRequestMu.RUnlock()
		return false, false
	}
	return true, true
}

// stopSharedStoreRequests rejects new shared-store reads and waits for in-flight
// ones. Store reads cannot be cancelled, so a read stuck on the disk must not
// block shutdown forever.
func (listener *CarbonserverListener) stopSharedStoreRequests(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		listener.sharedRequestMu.Lock()
		listener.sharedStoreStopped = true
		listener.sharedRequestMu.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		listener.logger.Warn("shared-store requests still in flight after timeout; continuing shutdown",
			zap.Duration("timeout", timeout))
	}
}

func (listener *CarbonserverListener) endSharedStoreRequest(locked bool) {
	if locked {
		listener.sharedRequestMu.RUnlock()
	}
}

// RefreshMetricStoreIndex refreshes discovery from the committed store catalog.
// Existing indexes stay live if catalog traversal fails.
func (listener *CarbonserverListener) RefreshMetricStoreIndex() error {
	metricStore := listener.getMetricIndexStore()
	if metricStore == nil {
		return nil
	}
	return listener.updateMetricStoreIndex(metricStore)
}

func (listener *CarbonserverListener) SetMaxGlobs(maxGlobs int) {
	listener.maxGlobs = maxGlobs
}
func (listener *CarbonserverListener) SetEmptyResultOk(emptyResultOk bool) {
	listener.emptyResultOk = emptyResultOk
}
func (listener *CarbonserverListener) SetDoNotLog404s(doNotLog404s bool) {
	listener.doNotLog404s = doNotLog404s
}
func (listener *CarbonserverListener) SetFailOnMaxGlobs(failOnMaxGlobs bool) {
	listener.failOnMaxGlobs = failOnMaxGlobs
}
func (listener *CarbonserverListener) SetMaxMetricsGlobbed(m int) {
	listener.maxMetricsGlobbed = m
}
func (listener *CarbonserverListener) SetMaxMetricsRendered(m int) {
	listener.maxMetricsRendered = m
}
func (listener *CarbonserverListener) SetMaxFetchDataGoroutines(m int) {
	listener.maxFetchDataGoroutines = m
}

// SetListenerInheritor lets Listen take its HTTP socket from a stopping
// instance. inherit returns a nil listener when none is offered; commit is
// called once this listener serves and returns when the old one stopped.
func (listener *CarbonserverListener) SetListenerInheritor(inherit func(*net.TCPAddr) (net.Listener, func() error, error)) {
	listener.inheritListener = inherit
}

// HTTPListener returns the HTTP socket for handing to a successor.
func (listener *CarbonserverListener) HTTPListener() *net.TCPListener { return listener.tcpListener }

// StopAccepting closes the HTTP socket without draining requests. Keep-alive is
// disabled so in-flight responses close their connections; Stop still drains.
func (listener *CarbonserverListener) StopAccepting() {
	listener.stoppedAccepting.Store(true)
	if listener.httpServer != nil {
		listener.httpServer.SetKeepAlivesEnabled(false)
	}
	if listener.tcpListener != nil {
		_ = listener.tcpListener.Close()
	}
}

func (listener *CarbonserverListener) trackConnState(c net.Conn, state http.ConnState) {
	if state == http.StateClosed || state == http.StateHijacked {
		listener.connStates.Delete(c)
	} else {
		listener.connStates.Store(c, state)
	}
}

// waitBusyConns waits until every open connection is idle. http.Server drops,
// without a response, a request it reads once Shutdown began; after a socket
// handoff, connections accepted just before StopAccepting may still be unread.
func (listener *CarbonserverListener) waitBusyConns(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		busy := false
		listener.connStates.Range(func(_, state any) bool {
			busy = state.(http.ConnState) != http.StateIdle
			return !busy
		})
		if !busy {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (listener *CarbonserverListener) SetFLock(flock bool) {
	listener.flock = flock
}
func (listener *CarbonserverListener) SetBuckets(buckets int) {
	listener.buckets = buckets
}
func (listener *CarbonserverListener) SetScanFrequency(scanFrequency time.Duration) {
	listener.scanFrequency = scanFrequency
}
func (listener *CarbonserverListener) SetQuotaUsageReportFrequency(quotaUsageReportFrequency time.Duration) {
	listener.quotaUsageReportFrequency = quotaUsageReportFrequency
}
func (listener *CarbonserverListener) SetMaxCreatesPerSecond(maxCreatesPerSecond int) {
	listener.maxCreatesPerSecond = maxCreatesPerSecond
}
func (listener *CarbonserverListener) SetReadTimeout(readTimeout time.Duration) {
	listener.readTimeout = readTimeout
}
func (listener *CarbonserverListener) SetIdleTimeout(idleTimeout time.Duration) {
	listener.idleTimeout = idleTimeout
}
func (listener *CarbonserverListener) SetWriteTimeout(writeTimeout time.Duration) {
	listener.writeTimeout = writeTimeout
}
func (listener *CarbonserverListener) SetRequestTimeout(requestTimeout time.Duration) {
	listener.requestTimeout = requestTimeout
}
func (listener *CarbonserverListener) SetCompressed(compressed bool) {
	listener.compressed = compressed
}
func (listener *CarbonserverListener) SetRemoveEmptyFile(remove bool) {
	listener.removeEmptyFile = remove
}
func (listener *CarbonserverListener) SetMetricsAsCounters(metricsAsCounters bool) {
	listener.metricsAsCounters = metricsAsCounters
}
func (listener *CarbonserverListener) SetQueryCacheEnabled(enabled bool) {
	listener.queryCacheEnabled = enabled
}

// SetQueryCacheCanonicalKeys allows equivalent target permutations to share a
// reply. The cached reply retains the ordering of the request that filled it.
func (listener *CarbonserverListener) SetQueryCacheCanonicalKeys(enabled bool) {
	listener.queryCacheCanonicalKeys.Store(enabled)
}
func (listener *CarbonserverListener) SetQueryCacheSizeMB(size int) {
	listener.queryCacheSizeMB = size
}

// SetQueryCacheCompression selects how /render cache entries are stored:
// "gzip" or "none".
func (listener *CarbonserverListener) SetQueryCacheCompression(compression string) error {
	switch compression {
	case "gzip":
		listener.queryCacheGzip = true
	case "none":
		listener.queryCacheGzip = false
	default:
		return fmt.Errorf("unknown query-cache-compression %q, want \"gzip\" or \"none\"", compression)
	}
	return nil
}
func (listener *CarbonserverListener) SetStreamingQueryCacheEnabled(enabled bool) {
	listener.streamingQueryCacheEnabled = enabled
}
func (listener *CarbonserverListener) SetFindCacheEnabled(enabled bool) {
	listener.findCacheEnabled = enabled
}
func (listener *CarbonserverListener) SetFindCacheSizeMB(size int) {
	listener.findCacheSizeMB = size
}
func (listener *CarbonserverListener) SetGlobCacheEnabled(enabled bool) {
	listener.globCacheEnabled = enabled
}
func (listener *CarbonserverListener) SetGlobCacheSizeMB(size int) {
	listener.globCacheSizeMB = size
}
func (listener *CarbonserverListener) SetTrigramIndex(enabled bool) {
	listener.trigramIndex = enabled
}
func (listener *CarbonserverListener) SetTrieIndex(enabled bool) {
	listener.trieIndex = enabled
}
func (listener *CarbonserverListener) SetCacheGetMetricsFunc(recentMetricsFunc func() []map[string]struct{}) {
	listener.cacheGetRecentMetrics = recentMetricsFunc
}
func (listener *CarbonserverListener) SetConfigRetriever(retriever configRetriever) {
	listener.whisperGetConfig = retriever
}
func (listener *CarbonserverListener) SetConcurrentIndex(enabled bool) {
	listener.concurrentIndex = enabled
}
func (listener *CarbonserverListener) SetRealtimeIndex(num int) *helper.MetricQueue {
	listener.realtimeIndex = num
	if num > 0 {
		listener.newMetricsQueue = helper.NewMetricQueue()
	} else {
		listener.newMetricsQueue = nil
	}
	return listener.newMetricsQueue
}
func (listener *CarbonserverListener) SetFileListCacheVersion(version int) {
	listener.fileListCacheVersion = FLCVersion(version)
}
func (listener *CarbonserverListener) SetFileListCache(path string) {
	listener.fileListCache = path
}

// SetScanWorkers sets the number of parallel full-scan workers: 0 picks a
// default from GOMAXPROCS, 1 keeps the sequential scan.
func (listener *CarbonserverListener) SetScanWorkers(workers int) {
	listener.scanWorkers = workers
}
func (listener *CarbonserverListener) SetInternalStatsDir(dbPath string) {
	listener.internalStatsDir = dbPath
}
func (listener *CarbonserverListener) SetPercentiles(percentiles []int) {
	listener.percentiles = percentiles
}
func (listener *CarbonserverListener) SetEstimateSize(f func(metric string) (logicalSize, physicalSize, dataPoints int64)) {
	listener.estimateSize = f
}
func (listener *CarbonserverListener) SetQuotas(quotas []*Quota) {
	listener.quotas.Store(quotas)
}
func (listener *CarbonserverListener) isQuotaEnabled() bool {
	return listener.getQuotas() != nil
}
func (listener *CarbonserverListener) ShouldThrottleMetric(ps *points.Points, inCache bool) bool {
	fidx := listener.CurrentFileIndex()
	if fidx == nil || fidx.trieIdx == nil {
		return listener.isQuotaEnabled()
	}

	var throttled = fidx.trieIdx.throttle(ps, inCache)

	return throttled
}

// MetricExists checks the published concurrent trie without glob expansion.
// An unavailable or non-concurrent index must not suppress notifications.
func (listener *CarbonserverListener) MetricExists(metric string) bool {
	if !listener.trieIndex || !listener.concurrentIndex {
		return false
	}
	fidx := listener.CurrentFileIndex()
	if fidx == nil || fidx.trieIdx == nil {
		return false
	}
	_, isNew := fidx.trieIdx.metricPath(metric, nil)
	return !isNew
}

// WarmupIndex loads the saved trie before the HTTP listener starts. It does not
// scan the filesystem: restore may still be creating files, and its disk writes
// should not compete with a full directory walk. Listen starts that walk after
// warmup finishes, including when the saved index is absent or corrupt.
// Configure the listener fully before calling this method.
func (listener *CarbonserverListener) WarmupIndex() {
	listener.warmupIndex(nil)
}

// WarmupIndexWithPending incorporates validated saved names before the first
// quota refresh and publication. prepare may wait for parallel checkpoint I/O;
// it must finish even when that checkpoint cannot be used. The first visitor
// inserts names known to be absent from this exact generation. The second
// checks membership first, for reconciling every name from an older checkpoint.
func (listener *CarbonserverListener) WarmupIndexWithPending(prepare func(string, func(string) error, func(string) error) error) {
	listener.warmupIndex(prepare)
}

func (listener *CarbonserverListener) warmupIndex(prepare func(string, func(string) error, func(string) error) error) {
	if listener.getMetricIndexStore() != nil && prepare == nil || !listener.trieIndex || listener.scanFrequency == 0 || listener.fileListCache == "" {
		return
	}
	listener.indexWarmupOnce.Do(func() {
		listener.indexWarmupDone = make(chan struct{})
		listener.indexWorkers.Add(1)
		go func() {
			defer listener.indexWorkers.Done()
			defer close(listener.indexWarmupDone)
			listener.updateFileListWithPending(listener.whisperData, nil, nil, true, prepare)
		}()
	})
}

func (listener *CarbonserverListener) SetMaxInflightRequests(m uint64) {
	listener.MaxInflightRequests = m
}
func (listener *CarbonserverListener) SetNoServiceWhenIndexIsNotReady(no bool) {
	listener.NoServiceWhenIndexIsNotReady = no
}
func (listener *CarbonserverListener) SetHeavyGlobQueryRateLimiters(rls []*GlobQueryRateLimiter) {
	listener.globQueryRateLimiters = rls
}
func (listener *CarbonserverListener) SetAPIPerPathRateLimiter(rls map[string]*ApiPerPathRatelimiter) {
	listener.apiPerPathRatelimiter = rls
}

func (listener *CarbonserverListener) SetRenderTraceLoggingEnabled(enabled bool) {
	listener.renderTraceLoggingEnabled = enabled
}

// skipcq: RVV-B0011
func (listener *CarbonserverListener) CurrentFileIndex() *fileIndex {
	p := listener.fileIdx.Load()
	if p == nil {
		return nil
	}
	return p.(*fileIndex)
}

func (listener *CarbonserverListener) UpdateFileIndex(fidx *fileIndex) {
	if fidx != nil && fidx.trieIdx != nil && fidx.trieIdx.snapshot != nil {
		if memo := fidx.trieIdx.snapshot.admissionMemo; memo != nil {
			// Retired and current generations contribute to the same counters.
			memo.metrics.CompareAndSwap(nil, listener.metrics)
		}
	}
	listener.fileIdx.Store(fidx)
	if fidx != nil && fidx.trieIdx != nil && listener.quotaIndexReady != nil {
		listener.quotaIndexOnce.Do(func() { close(listener.quotaIndexReady) })
	}
}

// WaitForQuotaIndex keeps live input/capture replay behind the first complete
// quota accounting. Listen starts the updater first; raw input may spool while
// it builds the index. A failed scan never turns unknown usage into zero usage.
func (listener *CarbonserverListener) WaitForQuotaIndex() error {
	if !listener.isQuotaEnabled() {
		return nil
	}
	if !listener.trieIndex || listener.getMetricIndexStore() == nil && listener.scanFrequency == 0 {
		return fmt.Errorf("quota enforcement requires an active trie index updater")
	}
	select {
	case <-listener.quotaIndexReady:
		return nil
	case <-listener.exitChan:
		return fmt.Errorf("quota index initialization stopped")
	}
}

// ShouldThrottleCreation enforces storage limits for raw restart input.
// Accepted history uses separate recovery sources and never calls this hook.
// Throughput windows continue to account live input through the ordinary hook.
func (listener *CarbonserverListener) ShouldThrottleCreation(ps *points.Points, inCache bool) bool {
	fidx := listener.CurrentFileIndex()
	if fidx == nil || fidx.trieIdx == nil {
		return listener.isQuotaEnabled()
	}
	if inCache {
		return false
	}
	ti := fidx.trieIdx
	if _, isNew := ti.metricPath(ps.Metric, nil); !isNew {
		return false
	}
	dirs, isNew := ti.metricDirs(ps)
	// Replay time is unrelated to arrival time: do not charge throughput or
	// the creates-per-second limiter again when a durable source is replayed.
	return isNew && ti.throttleUsage(ps, dirs)
}

// skipcq: RVV-A0005
func (listener *CarbonserverListener) UpdateMetricsAccessTimes(metrics map[string]int64, initial bool) {
	idx := listener.CurrentFileIndex()
	if idx == nil {
		return
	}
	listener.fileIdxMutex.Lock()
	defer listener.fileIdxMutex.Unlock()

	batch := new(leveldb.Batch)
	for m, t := range metrics {
		if _, ok := idx.details[m]; ok {
			idx.details[m].RdTime = t
		} else {
			idx.details[m] = &protov3.MetricDetails{RdTime: t}
		}
		idx.accessTimes[m] = t

		if !initial && listener.db != nil {
			buf := make([]byte, 10)
			binary.PutVarint(buf, t)
			batch.Put([]byte(m), buf)
		}
	}

	if !initial && listener.db != nil {
		err := listener.db.Write(batch, nil)
		if err != nil {
			listener.logger.Info("Error updating database",
				zap.Error(err),
			)
		}
	}
}

func (listener *CarbonserverListener) UpdateMetricsAccessTimesByRequest(metrics []string) {
	now := time.Now().Unix()

	accessTimes := make(map[string]int64)
	for _, m := range metrics {
		accessTimes[m] = now
	}

	listener.UpdateMetricsAccessTimes(accessTimes, false)
}

func splitAndInsert(cacheMetricNames map[string]struct{}, newCacheMetricNames []map[string]struct{}, storable func(string) bool) map[string]struct{} {
	// splits each new metric from cache-scan and inserts
	// into the current cacheMetricNames map
	// in: new.metric.name1 --> split by "."
	// insert "/new" , "/new/metric", "/new/metric/name1.wsp" into the
	// metricsName map. This is inline with the inserts
	// during filescan walk
	for _, shardAddMap := range newCacheMetricNames {
		for newMetric := range shardAddMap {
			if !storable(newMetric) {
				continue
			}
			split := strings.Split(newMetric, ".")
			fileName := "/"
			for i, seg := range split {
				fileName = filepath.Join(fileName, seg)
				if i == len(split)-1 {
					fileName += ".wsp"
				}
				if _, ok := cacheMetricNames[fileName]; !ok {
					cacheMetricNames[fileName] = struct{}{}
				}
			}
		}
	}
	return cacheMetricNames
}

// waitForInitialIndex orders periodic updates after initial publication and
// allows shutdown while the startup index is still being constructed.
func (listener *CarbonserverListener) waitForInitialIndex(exit <-chan struct{}) bool {
	if listener.indexWarmupDone == nil {
		return true
	}
	select {
	case <-listener.indexWarmupDone:
		return true
	case <-exit:
		return false
	}
}

// fileListStatTickers selects quota accounting or lightweight metric counts.
// The caller owns the returned stop function, including the no-ticker case.
func (listener *CarbonserverListener) fileListStatTickers() (known, quotas <-chan time.Time, stop func()) {
	if listener.isQuotaEnabled() {
		ticker := time.NewTicker(listener.quotaUsageReportFrequency)
		return nil, ticker.C, ticker.Stop
	}
	if listener.trieIndex && listener.concurrentIndex && listener.realtimeIndex > 0 {
		ticker := time.NewTicker(time.Minute)
		return ticker.C, nil, ticker.Stop
	}
	return nil, nil, func() {}
}

func (listener *CarbonserverListener) fileListUpdater(dir string, scanFrequency <-chan time.Time, force <-chan struct{}, exit <-chan struct{}) {
	phasecpu.Set(phasecpu.Index)
	defer phasecpu.Set(phasecpu.Other)
	if !listener.waitForInitialIndex(exit) {
		return
	}
	stopRealtime := listener.startRealtimeIndexer(exit)
	defer stopRealtime()
	// Pending recovery delays scans, but the published index must still
	// service quota reloads and accounting while recovery is in progress.
	startupScanGate := listener.startupScanGate
	scanEvents, forceEvents := scanFrequency, force
	if startupScanGate != nil {
		scanEvents, forceEvents = nil, nil
	}
	cacheMetricNames := make(map[string]struct{})
	knownMetricsStatTicker, quotaAndUsageStatTicker, stopTickers := listener.fileListStatTickers()
	defer stopTickers()

uloop:
	for {
		phasecpu.Set(phasecpu.Index)
		select {
		case <-exit:
			return
		case <-startupScanGate:
			startupScanGate = nil
			scanEvents, forceEvents = scanFrequency, force
			continue uloop
		case <-scanEvents:
		case <-forceEvents:
		case <-knownMetricsStatTicker:
			// It's only useful when using realtime index as the
			// scanFrequency should be a long interval/duration
			// like 2 hours or more, and with concurrent and
			// realtime index, indexed metrics would grow even without disk scanning.
			listener.statKnownMetrics(knownMetricsStatTicker)

			continue uloop
		case <-listener.quotaReload:
			listener.refreshQuotaRules()

			continue uloop
		case <-quotaAndUsageStatTicker:
			listener.refreshQuotaAndUsage(quotaAndUsageStatTicker)
			continue uloop
		}

		if listener.cacheGetRecentMetrics != nil {
			// cacheMetricNames maintains all new metric names added in cache
			// when cache-scan is enabled in conf
			newCacheMetricNames := listener.cacheGetRecentMetrics()
			cacheMetricNames = splitAndInsert(cacheMetricNames, newCacheMetricNames, func(metric string) bool {
				_, ok := listener.storableMetricPath(metric)
				return ok
			})
		}

		listener.updateScheduledFileList(dir, cacheMetricNames, quotaAndUsageStatTicker)
	}
}

func (listener *CarbonserverListener) updateScheduledFileList(dir string, cacheMetricNames map[string]struct{}, quotaAndUsageStatTicker <-chan time.Time) {
	previous := listener.CurrentFileIndex()
	if listener.updateFileList(dir, cacheMetricNames, quotaAndUsageStatTicker) {
		listener.logger.Info("file list updated with cache, starting a new scan immediately")
		listener.updateFileList(dir, cacheMetricNames, quotaAndUsageStatTicker)
	}
	if listener.scanTicker == nil || !listener.UsesSharedCatalogIndex() {
		return
	}
	current := listener.CurrentFileIndex()
	if current != nil && current.trieIdx != nil && current.trieIdx.snapshot != nil &&
		(previous == nil || current.trieIdx != previous.trieIdx) {
		// A full mapped build can outlast scan-frequency. Let quota/accounting
		// ticks run and wait a full interval before the next periodic scan.
		listener.scanTicker.Reset(listener.scanFrequency)
	}
}

// Consume only the current backlog so a busy producer cannot starve the scan.
func (listener *CarbonserverListener) drainRealtimeMetrics(trie *trieIndex) {
	for remaining := listener.newMetricsQueue.Len(); remaining > 0; {
		batch := listener.newMetricsQueue.Take(min(4096, remaining))
		if len(batch) == 0 {
			return
		}
		for _, metric := range batch {
			listener.insertRealtimeMetric(trie, metric)
		}
		listener.newMetricsQueue.Ack(batch)
		remaining -= len(batch)
	}
}

func (listener *CarbonserverListener) insertRealtimeMetric(trie *trieIndex, metric string) *trieNode {
	before := trie.getFileCount()
	node, err, handled := listener.insertRealtimeCanonical(trie, metric)
	if !handled {
		path, ok := listener.storableMetricPath(metric)
		if !ok {
			listener.realtimeMetricDropped(metric)
			return nil
		}
		node, err = trie.insert(path, 0, 0, 0, 0)
	}
	if err != nil {
		listener.realtimeMetricDropped(metric)
		listener.logTrieInsertError(listener.logger, "failed to insert realtime metric", metric, err)
		return nil
	}
	if node != nil && trie.getFileCount() != before {
		node.pending.Store(true)
	}
	return node
}

// storableMetricPath returns a virtual index path and checks the active
// backend's name limits. Only the Whisper backend creates a file at this path.
func (listener *CarbonserverListener) storableMetricPath(metric string) (string, bool) {
	path := "/" + filepath.Clean(strings.ReplaceAll(metric, ".", "/")+".wsp")
	if listener.getMetricStore() != nil {
		return path, store.ValidateMetricName(metric) == nil && metricStoreIndexableName(metric)
	}
	return path, strings.IndexByte(metric, ';') >= 0 || helper.WhisperPathFits(listener.whisperData+path)
}

func (listener *CarbonserverListener) startFileListUpdater(dir string, scanFrequency <-chan time.Time, force <-chan struct{}, exit <-chan struct{}) {
	listener.indexWorkers.Add(1)
	go func() {
		defer listener.indexWorkers.Done()
		listener.fileListUpdater(dir, scanFrequency, force, exit)
	}()
}

func (listener *CarbonserverListener) statKnownMetrics(knownMetricsStatTicker <-chan time.Time) {
	listener.metricStoreIndexMu.Lock()
	defer listener.metricStoreIndexMu.Unlock()
	defer func() {
		// drain remaining blocked tickers
		for {
			select {
			case <-knownMetricsStatTicker:
			default:
				return
			}
		}
	}()

	fidx := listener.CurrentFileIndex()
	if fidx == nil || fidx.trieIdx == nil {
		return
	}

	start := time.Now()
	count, files, dirs, _, _, _, _, _ := fidx.trieIdx.countNodes()
	atomic.StoreUint64(&listener.metrics.TrieNodes, uint64(count))
	atomic.StoreUint64(&listener.metrics.TrieFiles, uint64(files))
	atomic.StoreUint64(&listener.metrics.TrieDirs, uint64(dirs))
	atomic.StoreUint64(&listener.metrics.ThrottledCreates, fidx.trieIdx.throttledCreates.Load()) // throttled per minute
	fidx.trieIdx.throttledCreates.Add(-fidx.trieIdx.throttledCreates.Load())
	atomic.StoreUint64(&listener.metrics.MaxCreatesPerSecond, uint64(listener.maxCreatesPerSecond))
	// set using the indexed files, instead of returning on-disk files.
	//
	// WHY: with concurrent and realtime index, disk scan should be set at
	// am interval like 2 hours or longer. counting the files in trie index
	// gives us more timely visibilitty on how many metrics are known now.
	atomic.StoreUint64(&listener.metrics.MetricsKnown, uint64(files))

	atomic.StoreUint64(&listener.metrics.TrieCountNodesTimeNs, uint64(time.Since(start)))

	listener.logger.Debug(
		"trieIndex.countNodes",
		zap.Duration("trie_count_nodes_time", time.Since(start)),
	)
}

func (listener *CarbonserverListener) refreshQuotaAndUsage(quotaAndUsageStatTicker <-chan time.Time) {
	listener.metricStoreIndexMu.Lock()
	defer listener.metricStoreIndexMu.Unlock()
	listener.refreshIndexQuotaAndUsageLocked(listener.CurrentFileIndex(), quotaAndUsageStatTicker)
}

func (listener *CarbonserverListener) refreshIndexQuotaAndUsageLocked(fidx *fileIndex, quotaAndUsageStatTicker <-chan time.Time) {
	phasecpu.Set(phasecpu.Quota)
	defer phasecpu.Set(phasecpu.Index)
	defer func() {
		// Loading the initial index may take longer than the quota interval.
		// This refresh also satisfies ticks queued while initialization ran.
		for {
			select {
			case <-quotaAndUsageStatTicker:
			default:
				return
			}
		}
	}()

	// Publication passes the next index before installing it as current.
	// Always account against the supplied generation, including shared stores.
	sharedStore := listener.getMetricIndexStore() != nil

	if !listener.isQuotaEnabled() || (!sharedStore && (!listener.concurrentIndex || listener.realtimeIndex <= 0)) || fidx == nil || fidx.trieIdx == nil {
		return
	}

	quotaStart := time.Now()
	throughputs, err := fidx.trieIdx.applyQuotas(listener.quotaUsageReportFrequency, listener.getQuotas()...)
	if err != nil {
		listener.logger.Error(
			"refreshQuotaAndUsage",
			zap.Error(err),
		)
	}

	quotaTime := uint64(time.Since(quotaStart))
	atomic.StoreUint64(&listener.metrics.QuotaApplyTimeNs, quotaTime)
	atomic.StoreUint64(&listener.metrics.ThrottledCreates, fidx.trieIdx.throttledCreates.Load()) // throttled per minute
	fidx.trieIdx.throttledCreates.Add(-fidx.trieIdx.throttledCreates.Load())
	atomic.StoreUint64(&listener.metrics.MaxCreatesPerSecond, uint64(listener.maxCreatesPerSecond))

	usageStart := time.Now()
	files := fidx.trieIdx.refreshUsage(throughputs)
	usageTime := uint64(time.Since(usageStart))
	atomic.StoreUint64(&listener.metrics.UsageRefreshTimeNs, usageTime)

	// set using the indexed files, instead of returning on-disk files.
	//
	// WHY: quota subsystem atm can only be enabled along with concurrent
	// and realtime index, and with concurrent and realtime index, disk
	// scan should be set at an interval like 2 hours or longer. counting
	// the files in trie index gives us more timely visibility into how
	// many metrics are known now.
	atomic.StoreUint64(&listener.metrics.MetricsKnown, files)

	// WHY select: avoid potential block
	select {
	case listener.quotaAndUsageMetrics <- fidx.trieIdx.qauMetrics:
	default:
	}
	fidx.trieIdx.qauMetrics = nil

	listener.logger.Debug(
		"refreshQuotaAndUsage",
		zap.Uint64("quota_apply_time", quotaTime),
		zap.Uint64("usage_refresh_time", usageTime),
	)
}

func metricFileSizes(path string, info os.FileInfo) (logical, physical int64, err error) {
	add := func(info os.FileInfo) {
		logical += info.Size()
		size := info.Size()
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			size = stat.Blocks * 512
		}
		physical += size
	}

	add(info)
	sidecar, err := os.Stat(whisper.OutOfOrderSidecarPath(path))
	if errors.Is(err, os.ErrNotExist) {
		return logical, physical, nil
	}
	if err != nil {
		return logical, physical, err
	}
	add(sidecar)

	return logical, physical, nil
}

type fileListUpdate struct {
	incrementalSpool      FileListCache
	incrementalSpoolErr   error
	listener              *CarbonserverListener
	logger                *zap.Logger
	started               time.Time
	fileIndex             *fileIndex
	files                 []string
	filesLen              int
	details               map[string]*protov3.MetricDetails
	trieIdx               *trieIndex
	metricsKnown          uint64
	oooFiles              uint64
	oooPhysicalBytes      uint64
	lockFiles             uint64
	infos                 []zap.Field
	cacheMetricNames      map[string]struct{}
	cacheMetricLen        int
	cacheIndexRuntime     time.Duration
	readFromCache         bool
	fileListCacheReader   FileListCache
	fileListCacheEntry    FLCEntry
	fileListCache         FileListCache
	snapshotWriter        *indexSnapshotWriter
	snapshotReady         bool
	catalogRecovery       bool
	snapshotNotifications map[string]*trieNode
	acceptRealtime        bool
	scanCancelled         bool
	scanFailed            bool
}

func newFileListUpdate(listener *CarbonserverListener, cacheMetricNames map[string]struct{}) *fileListUpdate {
	listener.metricStoreIndexMu.Lock()
	defer listener.metricStoreIndexMu.Unlock()
	u := &fileListUpdate{
		listener: listener, logger: listener.logger.With(zap.String("handler", "fileListUpdated")), started: time.Now(),
		fileIndex: listener.CurrentFileIndex(), details: make(map[string]*protov3.MetricDetails), cacheMetricNames: cacheMetricNames, cacheMetricLen: len(cacheMetricNames),
	}
	if listener.trieIndex {
		if u.fileIndex == nil || !listener.concurrentIndex {
			u.trieIdx = newTrie(".wsp", listener.maxCreatesPerSecond, listener.estimateSize)
			u.trieIdx.builder = &trieBulkBuilder{}
		} else {
			u.trieIdx = u.fileIndex.trieIdx
			u.trieIdx.root.gen++
		}
	}
	u.populateCacheMetrics(cacheMetricNames)
	listener.realtimeScan = u
	return u
}

func (u *fileListUpdate) populateCacheMetrics(cacheMetricNames map[string]struct{}) {
	started := time.Now()
	for fileName := range cacheMetricNames {
		if u.listener.trieIndex {
			if _, err := u.trieIdx.insert(fileName, 0, 0, 0, 0); err != nil {
				u.listener.logTrieInsertError(u.logger, "error populating index from cache indexMap", fileName, err)
			}
		} else {
			u.files = append(u.files, fileName)
		}
		if strings.HasSuffix(fileName, ".wsp") {
			u.metricsKnown++
		}
	}
	u.cacheIndexRuntime = time.Since(started)
}

func (listener *CarbonserverListener) updateFileList(dir string, cacheMetricNames map[string]struct{}, quotaAndUsageStatTicker <-chan time.Time) bool {
	return listener.updateFileListWithCache(dir, cacheMetricNames, quotaAndUsageStatTicker, false)
}

func (listener *CarbonserverListener) updateFileListWithCache(dir string, cacheMetricNames map[string]struct{}, quotaAndUsageStatTicker <-chan time.Time, cacheOnly bool) (readFromCache bool) {
	return listener.updateFileListWithPending(dir, cacheMetricNames, quotaAndUsageStatTicker, cacheOnly, nil)
}

func (listener *CarbonserverListener) updateFileListWithPending(dir string, cacheMetricNames map[string]struct{}, quotaAndUsageStatTicker <-chan time.Time, cacheOnly bool, prepare func(string, func(string) error, func(string) error) error) (readFromCache bool) {
	metricStore := listener.getMetricIndexStore()
	if metricStore != nil && !(cacheOnly && prepare != nil) {
		if err := listener.updateMetricStoreIndex(metricStore); err != nil {
			listener.reportMetricStoreIndexUpdateError(err)
		}
		return false
	}
	// Shared catalog reconciliation performs no legacy-file I/O. Holding this
	// gate across it would delay source retirement and native-copy readiness.
	listener.legacyWhisperMu.RLock()
	defer listener.legacyWhisperMu.RUnlock()
	logger := listener.logger.With(zap.String("handler", "fileListUpdated"))
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic encountered",
				zap.Stack("stack"),
				zap.Any("error", r),
			)
		}
	}()
	u := newFileListUpdate(listener, cacheMetricNames)
	defer func() {
		listener.metricStoreIndexMu.Lock()
		listener.realtimeScan, listener.realtimeNext = nil, nil
		listener.metricStoreIndexMu.Unlock()
	}()
	u.catalogRecovery = metricStore != nil && cacheOnly && prepare != nil
	defer func() { readFromCache = u.readFromCache }()
	defer u.closeFileListCaches()
	if !u.loadFileListCache(cacheOnly) {
		return false
	}
	listener.metricStoreIndexMu.Lock()
	u.acceptRealtime = true
	listener.metricStoreIndexMu.Unlock()
	if u.catalogRecovery && (u.trieIdx == nil || u.trieIdx.snapshot == nil) {
		return false
	}
	if !u.readFromCache && !u.scanFiles(dir, quotaAndUsageStatTicker) {
		return false
	}
	if prepare != nil && u.trieIdx != nil && u.trieIdx.snapshot != nil {
		if err := prepare(u.trieIdx.recoveryID, u.insertPendingMetric, u.reconcilePendingMetric); err != nil {
			logger.Warn("saved metric names unavailable", zap.Error(err))
			return false
		}
		u.metricsKnown = u.trieIdx.snapshot.manifest.Records + uint64(u.trieIdx.getFileCount())
	}
	u.pruneRealtimeMetrics()
	u.closeFileListCaches()
	if u.snapshotReady && u.trieIdx != nil {
		u.replaceSnapshot()
	}
	return u.publish(dir, quotaAndUsageStatTicker)
}

func (u *fileListUpdate) loadFileListCache(cacheOnly bool) bool {
	if !u.listener.trieIndex || u.fileIndex != nil || u.listener.fileListCache == "" {
		return !cacheOnly
	}
	if u.listener.concurrentIndex || u.listener.mapsV2ClassicIndex() {
		started := time.Now()
		pending := newTrie(".wsp", u.listener.maxCreatesPerSecond, u.listener.estimateSize)
		pending.builder = &trieBulkBuilder{}
		var overlay *trieIndex
		var overlayBase string
		var overlayErr error
		var overlayRead sync.WaitGroup
		overlayRead.Go(func() {
			overlay, overlayBase, overlayErr = pending.readSnapshotOverlay(u.listener.fileListCache)
		})
		snapshot, err := u.listener.openSavedIndexSnapshot()
		overlayRead.Wait()
		if err != nil {
			// This one-time bootstrap uses the existing saved catalogue. Waiting
			// for a filesystem scan can starve behind repeated quota traversals
			// of a very large legacy trie before the first accelerator exists.
			u.logger.Info("building compact index from saved file list")
			snapshot, err = buildSnapshotFromCache(u.listener.fileListCache, u.listener.storageFilesystemPath(), u.listener.exitChan)
		}
		if err == nil {
			u.trieIdx = pending
			u.trieIdx.snapshot = snapshot
			if overlayErr == nil {
				overlayErr = u.trieIdx.installSnapshotOverlay(overlay, overlayBase)
			}
			if overlayErr != nil && !os.IsNotExist(overlayErr) {
				u.logger.Warn("saved index overlay unavailable", zap.Error(overlayErr))
			}
			u.metricsKnown = 0
			u.populateCacheMetrics(u.cacheMetricNames)
			u.metricsKnown = snapshot.manifest.Records + uint64(u.trieIdx.getFileCount())
			u.readFromCache = true
			u.infos = append(u.infos, zap.Duration("snapshot_load_time", time.Since(started)))
			return true
		} else if !os.IsNotExist(err) {
			u.logger.Warn("index snapshot unavailable; loading legacy cache", zap.Error(err))
		}
	}
	flc, err := NewFileListCache(u.listener.fileListCache, FLCVersionUnspecified, 'r')
	if err != nil {
		if !os.IsNotExist(err) {
			u.logger.Error("failed to read file list cache", zap.Error(err))
		}
		return !cacheOnly
	}
	u.fileListCacheReader = flc
	u.infos = append(u.infos, zap.Int("file_list_cache_version", int(flc.GetVersion())))
	u.readFromCache = true
	for u.readNextCacheEntry(flc) {
	}
	if u.stopped() {
		return false
	}
	return u.readFromCache || !cacheOnly
}

func (u *fileListUpdate) readNextCacheEntry(flc FileListCache) bool {
	select {
	case <-u.listener.exitChan:
		u.readFromCache = false
		return false
	default:
	}
	entry := &u.fileListCacheEntry
	var err error
	if reader, ok := flc.(interface{ readInto(*FLCEntry) error }); ok {
		err = reader.readInto(entry)
	} else {
		var next *FLCEntry
		next, err = flc.Read()
		if err == nil {
			*entry = *next
		}
	}
	if errors.Is(err, io.EOF) {
		return false
	}
	if err != nil {
		u.infos = append(u.infos, zap.NamedError("file_list_cache_read_error", err))
		u.resetTrie()
		return false
	}
	if entry.Path == "" {
		return true
	}
	if _, err := u.trieIdx.insert(entry.Path, entry.LogicalSize, entry.PhysicalSize, entry.DataPoints, entry.FirstSeenAt); err != nil {
		u.listener.logTrieInsertError(u.logger, "failed to read from file list cache", entry.Path, err)
		u.resetTrie()
		return false
	}
	u.filesLen++
	if strings.HasSuffix(entry.Path, ".wsp") {
		u.metricsKnown++
	}
	return true
}

func (u *fileListUpdate) resetTrie() {
	u.readFromCache = false
	u.trieIdx = newTrie(".wsp", u.listener.maxCreatesPerSecond, u.listener.estimateSize)
	u.trieIdx.builder = &trieBulkBuilder{}
}

func (u *fileListUpdate) scanFiles(dir string, quotaAndUsageStatTicker <-chan time.Time) bool {
	if u.listener.legacyWhisperDisabled.Load() {
		u.scanCancelled = true
		return false
	}
	if u.incrementalSpool != nil {
		return u.scanFilesSequential(dir, quotaAndUsageStatTicker)
	}
	if db := u.listener.getMetricStore(); db != nil && db.IncrementalSource() != "" {
		return u.scanIncrementalFiles(dir, quotaAndUsageStatTicker)
	}
	if workers := u.scanWorkers(dir); workers > 1 {
		return u.scanFilesParallel(dir, quotaAndUsageStatTicker, workers)
	}
	return u.scanFilesSequential(dir, quotaAndUsageStatTicker)
}

func (u *fileListUpdate) scanFilesSequential(dir string, quotaAndUsageStatTicker <-chan time.Time) bool {
	u.fileListCache = u.newFileListCacheWriter()
	u.logWhisperDataDir(dir)
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		return u.walkFile(path, info, err, quotaAndUsageStatTicker)
	})
	if u.scanCancelled {
		return false
	}
	if err != nil {
		u.scanFailed = true
		u.logger.Error("error getting file list", zap.Error(err))
	}
	return true
}

func (u *fileListUpdate) newFileListCacheWriter() FileListCache {
	if u.incrementalSpool != nil {
		return nil
	}
	if u.listener.fileListCache == "" {
		return nil
	}
	flc, err := NewFileListCache(u.listener.fileListCache, u.listener.fileListCacheVersion, 'w')
	if err != nil {
		if !os.IsNotExist(err) {
			u.logger.Error("failed to create file list cache", zap.Error(err))
		}
		return nil
	}
	u.infos = append(u.infos, zap.Int("file_list_cache_version", int(flc.GetVersion())))
	// The v2 catalog already serves find during the initial classic scan.
	// Otherwise build restart snapshots only when a read index is already live.
	if flc.GetVersion() == FLCVersion2 && (u.listener.mapsV2ClassicIndex() ||
		u.fileIndex != nil && u.listener.trieIndex && u.listener.concurrentIndex) {
		if writer, err := newIndexSnapshotWriter(u.listener.fileListCache, u.listener.storageFilesystemPath()); err != nil {
			u.logger.Warn("failed to prepare index snapshot", zap.Error(err))
		} else {
			u.snapshotWriter = writer
		}
	}
	return flc
}

func (u *fileListUpdate) closeFileListCaches() {
	defer func() { u.fileListCache, u.fileListCacheReader, u.snapshotWriter = nil, nil, nil }()
	complete := !u.scanCancelled && !u.scanFailed
	if u.fileListCache == nil {
		complete = false
	} else if !complete {
		if err := u.fileListCache.Abort(); err != nil {
			u.logger.Error("failed to abort file list cache", zap.Error(err))
		}
	} else if err := u.fileListCache.Close(); err != nil {
		complete = false
		u.logger.Error("failed to close flie list cache", zap.Error(err))
	}
	if u.snapshotWriter != nil {
		if complete {
			if err := u.snapshotWriter.finish(); err != nil {
				u.logger.Warn("failed to publish index snapshot", zap.Error(err))
			} else {
				u.snapshotReady = true
				u.logger.Info("index snapshot written", zap.Uint64("records", u.snapshotWriter.manifest.Records))
			}
		} else {
			_ = u.snapshotWriter.abort()
		}
	}
	if u.fileListCacheReader != nil {
		if err := u.fileListCacheReader.Close(); err != nil {
			u.logger.Error("failed to close file list cache", zap.Error(err))
		}
	}
}

func (u *fileListUpdate) logWhisperDataDir(dir string) {
	if fi, err := os.Lstat(dir); err != nil {
		u.logger.Error("failed to stat whisper data directory", zap.String("path", dir), zap.Error(err))
	} else if fi.Mode()&os.ModeSymlink == 1 {
		u.logger.Error("can't index symlink data dir", zap.String("path", dir))
	}
}

func (u *fileListUpdate) walkFile(path string, info os.FileInfo, walkErr error, quotaAndUsageStatTicker <-chan time.Time) error {
	if u.listener.legacyWhisperDisabled.Load() {
		if info != nil && !info.IsDir() {
			u.listener.unexpectedWhisperFile(path)
		}
		u.scanCancelled = true
		return filepath.SkipAll
	}

	if u.incrementalSpoolErr != nil {
		return u.incrementalSpoolErr
	}
	if u.cancelled() {
		return filepath.SkipAll
	}
	if walkErr != nil {
		// Compaction and cleanup can remove entries after the walk lists them.
		// A missing scan root still invalidates the scan.
		if errors.Is(walkErr, os.ErrNotExist) && path != u.listener.whisperData {
			return nil
		}
		u.scanFailed = true
		u.logger.Info("error processing", zap.String("path", path), zap.Error(walkErr))
		return nil
	}
	if info.IsDir() && info.Name() == whisperpath.Quarantine {
		return filepath.SkipDir
	}
	u.refreshQuotaAndRealtimeMetrics(quotaAndUsageStatTicker)
	if info.Mode().IsRegular() && strings.HasSuffix(info.Name(), ".lock") {
		u.lockFiles++
	}
	if info.Mode().IsRegular() && strings.HasSuffix(info.Name(), ".ooo") {
		u.oooFiles++
		size := info.Size()
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			size = stat.Blocks * 512
		}
		u.oooPhysicalBytes += uint64(size)
	}
	if info.IsDir() || strings.HasSuffix(info.Name(), ".wsp") {
		u.addFile(path, info)
	}
	return nil
}

func (u *fileListUpdate) cancelled() bool {
	if u.stopped() {
		u.scanCancelled = true
		return true
	}
	return false
}

func (u *fileListUpdate) stopped() bool {
	if u.listener.legacyWhisperDisabled.Load() && !u.catalogRecovery {
		return true
	}
	if !u.catalogRecovery && u.listener.getMetricIndexStore() != nil {
		return true
	}
	select {
	case <-u.listener.exitChan:
		return true
	default:
		return false
	}
}

func (u *fileListUpdate) refreshQuotaAndRealtimeMetrics(quotaAndUsageStatTicker <-chan time.Time) {
	select {
	case <-u.listener.quotaReload:
		u.listener.refreshQuotaRules()
	default:
	}
	if u.listener.isQuotaEnabled() {
		select {
		case <-quotaAndUsageStatTicker:
			u.listener.refreshQuotaAndUsage(quotaAndUsageStatTicker)
		default:
		}
	}
	// Realtime input has its own consumer; filesystem I/O cannot delay it.
}

func (u *fileListUpdate) addFile(path string, info os.FileInfo) {
	trimmedName := strings.TrimPrefix(path, u.listener.whisperData)
	isFullMetric := strings.HasSuffix(info.Name(), ".wsp")
	if u.incrementalSpool != nil {
		if isFullMetric {
			points, logical, physical := u.metricSizes(path, info, trimmedName, true)
			u.incrementalSpoolErr = u.incrementalSpool.Write(&FLCEntry{Path: trimmedName, LogicalSize: logical, PhysicalSize: physical, DataPoints: points})
			u.addMetricDetails(info, trimmedName, true, logical, physical)
		}
		return
	}
	u.filesLen++
	dataPoints, logicalSize, physicalSize := u.metricSizes(path, info, trimmedName, isFullMetric)
	firstSeenAt := u.indexFile(trimmedName, isFullMetric, logicalSize, physicalSize, dataPoints)
	u.cacheFile(trimmedName, isFullMetric, dataPoints, logicalSize, physicalSize, firstSeenAt)
	u.addMetricDetails(info, trimmedName, isFullMetric, logicalSize, physicalSize)
}

func (u *fileListUpdate) metricSizes(path string, info os.FileInfo, trimmedName string, isFullMetric bool) (dataPoints, logicalSize, physicalSize int64) {
	if !isFullMetric {
		return 0, 0, 0
	}
	if u.listener.estimateSize != nil {
		metric := strings.ReplaceAll(trimmedName, "/", ".")
		_, _, dataPoints = u.listener.estimateSize(metric[1 : len(metric)-4])
	}
	logicalSize, physicalSize, err := metricFileSizes(path, info)
	if err != nil {
		u.logger.Info("failed to stat out-of-order sidecar", zap.String("path", whisper.OutOfOrderSidecarPath(path)), zap.Error(err))
	}
	return dataPoints, logicalSize, physicalSize
}

func (u *fileListUpdate) indexFile(name string, isFullMetric bool, logicalSize, physicalSize, dataPoints int64) int64 {
	u.listener.metricStoreIndexMu.Lock()
	defer u.listener.metricStoreIndexMu.Unlock()
	if _, present := u.cacheMetricNames[name]; present {
		delete(u.cacheMetricNames, name)
		return 0
	}
	var firstSeenAt int64
	if !u.listener.trieIndex {
		u.files = append(u.files, name)
	} else if isFullMetric {
		// Do not materialize every mapped file as a heap node during a scan.
		if u.trieIdx.snapshot != nil {
			if entry, found, err := u.trieIdx.snapshot.lookup(name); err == nil && found {
				u.metricsKnown++
				if entry.FirstSeenAt == 0 {
					return u.trieIdx.snapshot.openedAt
				}
				return entry.FirstSeenAt
			}
		}
		node, err := u.trieIdx.insert(name, logicalSize, physicalSize, dataPoints, 0)
		if err != nil {
			u.listener.logTrieInsertError(u.logger, "updateFileList.trie: failed to index path", name, err)
		} else if node != nil && node.meta.Load() != nil {
			node.pending.Store(false)
			firstSeenAt = node.meta.Load().(*fileMeta).firstSeenAt
		}
	}
	if isFullMetric {
		u.metricsKnown++
	}
	return firstSeenAt
}

func (u *fileListUpdate) cacheFile(name string, isFullMetric bool, dataPoints, logicalSize, physicalSize, firstSeenAt int64) {
	if u.fileListCache == nil || (u.listener.trieIndex && !isFullMetric) {
		return
	}
	entry := FLCEntry{Path: name, DataPoints: dataPoints, LogicalSize: logicalSize, PhysicalSize: physicalSize, FirstSeenAt: firstSeenAt}
	if err := u.fileListCache.Write(&entry); err != nil {
		u.logger.Error("failed to write to file list cache", zap.Error(err))
		if err := u.fileListCache.Close(); err != nil {
			u.logger.Error("failed to close flie list cache", zap.Error(err))
		}
		u.fileListCache = nil
	}
	if u.snapshotWriter != nil {
		if err := u.snapshotWriter.append(&entry); err != nil {
			u.logger.Warn("failed to build index snapshot", zap.Error(err))
			_ = u.snapshotWriter.abort()
			u.snapshotWriter = nil
		}
	}
}

func (u *fileListUpdate) addMetricDetails(info os.FileInfo, name string, isFullMetric bool, logicalSize, physicalSize int64) {
	if !isFullMetric || u.listener.internalStatsDir == "" {
		return
	}
	details := stat.GetStat(info)
	details.Size = logicalSize
	details.RealSize = physicalSize
	metric := strings.ReplaceAll(name[1:len(name)-4], "/", ".")
	u.details[metric] = &protov3.MetricDetails{Size: details.Size, ModTime: details.MTime, ATime: details.ATime, RealSize: details.RealSize}
}

func (u *fileListUpdate) pruneRealtimeMetrics() {
	if !u.listener.concurrentIndex || u.trieIdx == nil {
		return
	}
	u.drainRealtimeMetrics()
	if u.trieIdx.builder != nil || u.scanFailed {
		return
	}
	// Check storage and cache outside the writer lock so reconciliation does
	// not stall realtime insertion. Scanned and newly notified leaves survive.
	_ = u.trieIdx.walkMutableMetrics(func(path []byte, node *trieNode) error {
		u.listener.metricStoreIndexMu.Lock()
		stale := node.gen != u.trieIdx.root.gen
		u.listener.metricStoreIndexMu.Unlock()
		if stale {
			name := string(path)
			keep := u.listener.cacheGet != nil && len(u.listener.cacheGet(name)) > 0
			if !keep && u.trieIdx.snapshot != nil {
				if db := u.listener.getMetricStore(); db != nil && db.IncrementalSource() != "" {
					_, err := db.Metadata(context.Background(), name)
					if err != nil && !errors.Is(err, store.ErrNotFound) {
						u.scanFailed = true
						u.logger.Error("reconcile native discovery before pruning", zap.String("metric", name), zap.Error(err))
						return err
					}
					keep = err == nil
				}
			}
			if !keep && node.pending.Load() && !u.listener.legacyWhisperDisabled.Load() {
				// Persistence may have removed the cache item after the walk listed
				// this directory. Verify only unconfirmed realtime leaves, not every
				// stored metric, and retain them on an I/O failure.
				path, _ := u.listener.storableMetricPath(name)
				_, err := os.Stat(u.listener.whisperData + path)
				keep = !errors.Is(err, os.ErrNotExist)
				if !keep {
					if db := u.listener.getMetricStore(); db != nil {
						_, err = db.Metadata(context.Background(), name)
						keep = !errors.Is(err, store.ErrNotFound)
					}
				}
			}
			if keep {
				u.listener.metricStoreIndexMu.Lock()
				node := u.listener.insertRealtimeMetric(u.trieIdx, name)
				u.rememberRealtimeMetric(name, node)
				u.listener.metricStoreIndexMu.Unlock()
			}
		}
		return nil
	})
	if u.scanFailed {
		return
	}
	u.listener.metricStoreIndexMu.Lock()
	u.trieIdx.prune()
	u.listener.metricStoreIndexMu.Unlock()
}

func (u *fileListUpdate) publish(dir string, quotaAndUsageStatTicker <-chan time.Time) bool {
	u.listener.metricStoreIndexMu.Lock()
	defer u.listener.metricStoreIndexMu.Unlock()
	freeSpace, totalSpace, ok := u.fileSystemSpace(dir)
	if !ok {
		return u.readFromCache
	}
	u.addNativeQuotaMetrics()
	fileScanRuntime := time.Since(u.started)
	if u.trieIdx != nil && u.trieIdx.snapshot != nil {
		u.metricsKnown = u.trieIdx.snapshot.manifest.Records + uint64(u.trieIdx.getFileCount())
	}
	atomic.StoreUint64(&u.listener.metrics.MetricsKnown, u.metricsKnown)
	atomic.AddUint64(&u.listener.metrics.FileScanTimeNS, uint64(fileScanRuntime.Nanoseconds()))
	index, indexType, indexSize, pruned, indexingRuntime := u.buildIndex(freeSpace, totalSpace)
	rdTimeUpdateRuntime := u.copyAccessTimes(index)
	if u.fileIndex == nil || (index.trieIdx != nil && index.trieIdx != u.fileIndex.trieIdx) {
		// The first published index must already enforce its configured quotas.
		quotaStarted := time.Now()
		u.listener.refreshIndexQuotaAndUsageLocked(index, quotaAndUsageStatTicker)
		u.infos = append(u.infos, zap.Duration("initial_quota_usage_time", time.Since(quotaStarted)))
	}
	// A complete snapshot may finish publication just as shutdown cancels the
	// updater. Install that same generation before the shutdown overlay is saved;
	// otherwise the live and on-disk bases would differ despite a complete scan.
	if u.stopped() && !u.snapshotReady {
		return false
	}
	if index.trieIdx != nil {
		index.trieIdx.builder = nil
	}
	u.listener.UpdateFileIndex(index)
	u.listener.realtimeNext = nil
	// File-list caches omit sidecars, and incomplete scans can undercount them.
	if !u.readFromCache && !u.scanFailed && !u.listener.legacyWhisperDisabled.Load() {
		atomic.StoreUint64(&u.listener.metrics.OOOFiles, u.oooFiles)
		atomic.StoreUint64(&u.listener.metrics.OOOPhysicalBytes, u.oooPhysicalBytes)
		atomic.StoreUint64(&u.listener.metrics.LockFiles, u.lockFiles)
	}
	u.logResult(fileScanRuntime, indexingRuntime, rdTimeUpdateRuntime, indexType, indexSize, pruned)
	return u.readFromCache
}

func (u *fileListUpdate) fileSystemSpace(dir string) (uint64, uint64, bool) {
	if u.listener.legacyWhisperDisabled.Load() || u.listener.getMetricIndexStore() != nil {
		dir = u.listener.storageFilesystemPath()
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		u.logger.Info("error getting FS Stats", zap.String("dir", dir), zap.Error(err))
		return 0, 0, false
	}
	var freeSpace uint64
	// diskspace can be negative and Bavail is therefore int64
	if stat.Bavail >= 0 { // nolint:staticcheck // skipcq: SCC-SA4003
		freeSpace = uint64(stat.Bavail) * uint64(stat.Bsize)
	}
	return freeSpace, stat.Blocks * uint64(stat.Bsize), true
}

func (u *fileListUpdate) buildIndex(freeSpace, totalSpace uint64) (*fileIndex, string, int, int, time.Duration) {
	index := &fileIndex{details: u.details, freeSpace: freeSpace, totalSpace: totalSpace, accessTimes: make(map[string]int64)}
	indexType, indexSize, pruned := "trigram", 0, 0
	started := time.Now()
	if u.listener.trieIndex {
		indexType, index.trieIdx = "trie", u.trieIdx
		if u.trieIdx.snapshot != nil {
			indexType = "snapshot+trie"
		}
		indexSize = u.addTrieStats(index)
	} else {
		index.files = u.files
		index.idx = trigram.NewIndex(u.files)
		pruned = index.idx.Prune(0.95)
		indexSize = len(index.idx)
	}
	runtime := time.Since(started)
	atomic.AddUint64(&u.listener.metrics.IndexBuildTimeNS, uint64(runtime.Nanoseconds()))
	return index, indexType, indexSize, pruned, runtime
}

func (u *fileListUpdate) addTrieStats(index *fileIndex) int {
	u.infos = append(u.infos, zap.Int("trie_depth", int(index.trieIdx.depth)), zap.String("longest_metric", index.trieIdx.longestMetric))
	started := time.Now()
	var count, files, dirs int
	if b := index.trieIdx.builder; b != nil {
		count, files, dirs = b.nodes, int(index.trieIdx.getFileCount()), b.dirs
		if index.trieIdx.snapshot != nil {
			files += int(index.trieIdx.snapshot.manifest.Records)
		}
	} else {
		count, files, dirs, _, _, _, _, _ = index.trieIdx.countNodes()
	}
	atomic.StoreUint64(&u.listener.metrics.TrieNodes, uint64(count))
	atomic.StoreUint64(&u.listener.metrics.TrieFiles, uint64(files))
	atomic.StoreUint64(&u.listener.metrics.TrieDirs, uint64(dirs))
	u.infos = append(u.infos, zap.Duration("trie_count_nodes_time", time.Since(started)))
	return count
}

func (u *fileListUpdate) copyAccessTimes(index *fileIndex) time.Duration {
	started := time.Now()
	if u.fileIndex == nil || u.listener.internalStatsDir == "" {
		return time.Since(started)
	}
	u.listener.fileIdxMutex.Lock()
	defer u.listener.fileIdxMutex.Unlock()
	for metric := range u.fileIndex.accessTimes {
		if details, ok := u.details[metric]; ok {
			details.RdTime = u.fileIndex.accessTimes[metric]
		} else {
			delete(u.fileIndex.accessTimes, metric)
			if u.listener.db != nil {
				u.listener.db.Delete([]byte(metric), nil)
			}
		}
	}
	index.accessTimes = u.fileIndex.accessTimes
	return time.Since(started)
}

func (u *fileListUpdate) logResult(fileScanRuntime, indexingRuntime, rdTimeUpdateRuntime time.Duration, indexType string, indexSize, pruned int) {
	u.infos = append(u.infos,
		zap.Duration("file_scan_runtime", fileScanRuntime), zap.Duration("indexing_runtime", indexingRuntime), zap.Duration("rdtime_update_runtime", rdTimeUpdateRuntime),
		zap.Duration("cache_index_runtime", u.cacheIndexRuntime), zap.Duration("total_runtime", time.Since(u.started)), zap.Int("Files", u.filesLen),
		zap.Int("index_size", indexSize), zap.Int("pruned_trigrams", pruned), zap.Int("cache_metric_len_before", u.cacheMetricLen),
		zap.Int("cache_metric_len_after", len(u.cacheMetricNames)), zap.Uint64("metrics_known", u.metricsKnown), zap.String("index_type", indexType), zap.Bool("read_from_cache", u.readFromCache),
	)
	u.logger.Info("file list updated", u.infos...)
}

func (*CarbonserverListener) logTrieInsertError(logger *zap.Logger, msg, metric string, err error) {
	zfields := []zap.Field{zap.Error(err), zap.String("metric", metric)}
	var ierr *trieInsertError
	if errors.As(err, &ierr) {
		zfields = append(zfields, zap.String("err_info", ierr.info))
	}
	logger.Error(msg, zfields...)
}

func (listener *CarbonserverListener) expandGlobs(ctx context.Context, query string, resultCh chan<- *ExpandedGlobResponse) {
	defer func() {
		if err := recover(); err != nil {
			resultCh <- &ExpandedGlobResponse{query, nil, nil, nil, 0, fmt.Errorf("%s\n%s", err, debug.Stack())}
		}
	}()

	release, err := listener.acquireGlobQuerySlot(ctx, query)
	if err != nil {
		resultCh <- &ExpandedGlobResponse{query, nil, nil, nil, 0, err}
		return
	}
	if release != nil {
		defer release()
	}

	logger := TraceContextToZap(ctx, listener.logger)
	matchedCount := 0
	started := time.Now()
	defer listener.logSlowGlobExpansion(logger, query, started, &matchedCount)

	if binding := listener.v2Catalog.Load(); binding != nil {
		response := listener.expandV2CatalogContext(ctx, binding, query)
		matchedCount = len(response.Files)
		resultCh <- response
		return
	}

	if listener.trieIndex && listener.CurrentFileIndex() != nil {
		files, leafs, nodes, lookups, err := listener.expandGlobsTrie(query)
		resultCh <- &ExpandedGlobResponse{query, files, leafs, nodes, lookups, err}
		return
	}

	files, leafs, err := listener.matchClassicTrigram(query, logger)
	matchedCount = len(files)
	resultCh <- &ExpandedGlobResponse{query, files, leafs, nil, 0, err}
}

func (listener *CarbonserverListener) matchClassicTrigram(query string, logger *zap.Logger) ([]string, []bool, error) {
	useGlob := listener.shouldUseFilesystemGlob(query)
	logger = logger.With(zap.Bool("use_glob", useGlob))

	/* things to glob:
	 * - carbon.relays  -> carbon.relays
	 * - carbon.re      -> carbon.relays, carbon.rewhatever
	 * - carbon.[rz]    -> carbon.relays, carbon.zipper
	 * - carbon.{re,zi} -> carbon.relays, carbon.zipper
	 * - match is either dir or .wsp file
	 * unfortunately, filepath.Glob doesn't handle the curly brace
	 * expansion for us */

	globs, err := listener.globPatterns(query, logger)
	if err != nil {
		return nil, nil, err
	}
	files := listener.expandGlobFiles(globs, useGlob)
	files, leafs := listener.normalizeGlobFiles(files)
	return files, leafs, nil
}

func (listener *CarbonserverListener) globPatterns(query string, logger *zap.Logger) ([]string, error) {
	query = strings.ReplaceAll(query, ".", "/")
	globs := []string{query}
	if !strings.HasSuffix(query, "*") {
		globs = append([]string{query + ".wsp"}, globs...)
		logger.Debug("appending file to globs struct", zap.Strings("globs", globs))
	}
	return listener.expandGlobBraces(globs)
}

func (listener *CarbonserverListener) expandGlobFiles(globs []string, useGlob bool) []string {
	fidx := listener.CurrentFileIndex()
	fallbackToFS := !listener.trigramIndex || fidx == nil || len(fidx.files) == 0
	files := listener.matchGlobIndex(fidx, globs, useGlob)
	if (useGlob || fallbackToFS) && listener.getMetricIndexStore() == nil && !listener.legacyWhisperDisabled.Load() {
		files = append(files, listener.matchGlobFilesystem(globs)...)
	}
	return files
}

func (listener *CarbonserverListener) matchGlobIndex(fidx *fileIndex, globs []string, useGlob bool) []string {
	if fidx == nil || useGlob {
		return nil
	}
	docs := make(map[trigram.DocID]struct{})
	for _, glob := range globs {
		matchGlobDocuments(fidx, glob, docs)
	}
	files := make([]string, 0, len(docs))
	for id := range docs {
		files = append(files, listener.whisperData+fidx.files[id])
	}
	sort.Strings(files)
	return files
}

func matchGlobDocuments(fidx *fileIndex, glob string, docs map[trigram.DocID]struct{}) {
	for _, id := range fidx.idx.QueryTrigrams(extractTrigrams(glob)) {
		docID := trigram.DocID(id)
		if _, seen := docs[docID]; seen {
			continue
		}
		matched, err := filepath.Match("/"+glob, fidx.files[id])
		if err == nil && matched {
			docs[docID] = struct{}{}
		}
	}
}

func (listener *CarbonserverListener) matchGlobFilesystem(globs []string) []string {
	listener.legacyWhisperMu.RLock()
	defer listener.legacyWhisperMu.RUnlock()
	if listener.legacyWhisperDisabled.Load() {
		return nil
	}
	var files []string
	for _, glob := range globs {
		if matched, err := filepath.Glob(listener.whisperData + "/" + glob); err == nil {
			files = append(files, matched...)
		}
	}
	return files
}

func (listener *CarbonserverListener) normalizeGlobFiles(files []string) ([]string, []bool) {
	listener.legacyWhisperMu.RLock()
	defer listener.legacyWhisperMu.RUnlock()
	leafs := make([]bool, len(files))
	virtual := listener.getMetricIndexStore() != nil || listener.legacyWhisperDisabled.Load()
	for i, path := range files {
		var info os.FileInfo
		if !virtual {
			var err error
			info, err = os.Stat(path)
			if err != nil && !os.IsNotExist(err) {
				continue
			}
		}
		path, leafs[i] = listener.normalizeGlobFile(path, info)
		files[i] = path
	}
	return files, leafs
}

func (listener *CarbonserverListener) normalizeGlobFile(path string, info os.FileInfo) (string, bool) {
	path = path[len(listener.whisperData+"/"):]
	leaf := strings.HasSuffix(path, ".wsp") && (info == nil || !info.IsDir())
	if leaf {
		path = path[:len(path)-4]
	}
	return strings.ReplaceAll(path, "/", "."), leaf
}

func (listener *CarbonserverListener) acquireGlobQuerySlot(ctx context.Context, query string) (func(), error) {
	for _, rl := range listener.globQueryRateLimiters {
		if !rl.pattern.MatchString(query) {
			continue
		}
		if cap(rl.maxInflightRequests) == 0 {
			return nil, fmt.Errorf("rejected by query rate limiter: %s", rl.pattern.String())
		}
		rl.maxInflightRequests <- struct{}{}
		if listener.checkRequestCtx(ctx) != nil {
			<-rl.maxInflightRequests
			return nil, fmt.Errorf("time out due to heavy glob query rate limiter: %s", rl.pattern.String())
		}
		return func() { <-rl.maxInflightRequests }, nil
	}
	return nil, nil
}

func (listener *CarbonserverListener) logSlowGlobExpansion(logger *zap.Logger, query string, started time.Time, matchedCount *int) {
	duration := time.Since(started)
	if duration <= time.Second {
		return
	}
	indexType := ""
	if listener.trieIndex {
		indexType = "trie"
		if listener.trigramIndex {
			indexType = "trie-trigram"
		}
	} else if listener.trigramIndex {
		indexType = "trigram"
	}
	logger.Info("slow_expand_globs", zap.Duration("time", duration), zap.String("query", query), zap.Int("matched_count", *matchedCount), zap.String("index_type", indexType))
}

func (listener *CarbonserverListener) shouldUseFilesystemGlob(query string) bool {
	star := strings.IndexByte(query, '*')
	return listener.getMetricIndexStore() == nil && listener.cacheGetRecentMetrics == nil && strings.IndexByte(query, '[') == -1 && strings.IndexByte(query, '?') == -1 && (star == -1 || star == len(query)-1)
}

// TODO(dgryski): add tests
func (listener *CarbonserverListener) expandGlobBraces(globs []string) ([]string, error) {
	for {
		bracematch := false
		var newglobs []string
		for _, glob := range globs {
			lbrace := strings.Index(glob, "{")
			rbrace := -1
			if lbrace > -1 {
				rbrace = strings.Index(glob[lbrace:], "}")
				if rbrace > -1 {
					rbrace += lbrace
				}
			}

			if lbrace > -1 && rbrace > -1 {
				bracematch = true
				expansion := glob[lbrace+1 : rbrace]
				parts := strings.Split(expansion, ",")
				for _, sub := range parts {
					if len(newglobs) > listener.maxGlobs {
						if listener.failOnMaxGlobs {
							return nil, errMaxGlobsExhausted
						}
						break
					}
					newglobs = append(newglobs, glob[:lbrace]+sub+glob[rbrace+1:])
				}
			} else {
				if len(newglobs) > listener.maxGlobs {
					if listener.failOnMaxGlobs {
						return nil, errMaxGlobsExhausted
					}
					break
				}
				newglobs = append(newglobs, glob)
			}
		}
		globs = newglobs
		if !bracematch {
			break
		}
	}
	return globs, nil
}

// runtimeStats returns the heap and GC figures Stat reports without
// runtime.ReadMemStats: it stops the world, which on a large heap takes
// milliseconds that every request in flight waits out, and Stat runs every
// metric interval.
func runtimeStats() (alloc, totalAlloc, numGC, pauseNS uint64) {
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(samples)
	var gc debug.GCStats
	debug.ReadGCStats(&gc)
	return samples[0].Value.Uint64(), samples[1].Value.Uint64(), uint64(gc.NumGC), uint64(gc.PauseTotal)
}

func (listener *CarbonserverListener) Stat(send helper.StatCallback) {
	senderRaw := helper.SendUint64
	sender := helper.SendAndSubstractUint64
	if listener.metricsAsCounters {
		sender = helper.SendUint64
	}
	alloc, totalAlloc, numGC, pauseNS := runtimeStats()

	sender("render_requests", &listener.metrics.RenderRequests, send)
	sender("notfound", &listener.metrics.NotFound, send)
	sender("find_requests", &listener.metrics.FindRequests, send)
	sender("find_zero", &listener.metrics.FindZero, send)
	sender("list_requests", &listener.metrics.ListRequests, send)
	sender("namespace_hashes_requests", &listener.metrics.NamespaceHashesRequests, send)
	sender("details_requests", &listener.metrics.DetailsRequests, send)
	sender("cache_hit", &listener.metrics.CacheHit, send)
	sender("cache_miss", &listener.metrics.CacheMiss, send)
	sender("snapshot_admission_memo_hit", &listener.metrics.SnapshotAdmissionMemoHit, send)
	sender("snapshot_admission_memo_miss", &listener.metrics.SnapshotAdmissionMemoMiss, send)
	sender("cache_work_time_ns", &listener.metrics.CacheWorkTimeNS, send)
	sender("cache_wait_time_fetch_ns", &listener.metrics.CacheWaitTimeFetchNS, send)
	sender("cache_requests", &listener.metrics.CacheRequestsTotal, send)
	sender("disk_wait_time_ns", &listener.metrics.DiskWaitTimeNS, send)
	sender("disk_requests", &listener.metrics.DiskRequests, send)
	sender("points_returned", &listener.metrics.PointsReturned, send)
	sender("metrics_returned", &listener.metrics.MetricsReturned, send)
	sender("find_metrics_found_without_response_cache", &listener.metrics.findMetricsFoundWithoutResponseCache, send)
	sender("throttled_creates", &listener.metrics.ThrottledCreates, send)
	sender("max_creates_per_second", &listener.metrics.MaxCreatesPerSecond, send)
	sender("fetch_size_bytes", &listener.metrics.FetchSize, send)
	sender("query_cache_raw_bytes", &listener.metrics.QueryCacheRawBytes, send)
	sender("query_cache_stored_bytes", &listener.metrics.QueryCacheStoredBytes, send)

	senderRaw("metrics_known", &listener.metrics.MetricsKnown, send)
	senderRaw("oooFiles", &listener.metrics.OOOFiles, send)
	senderRaw("oooPhysicalBytes", &listener.metrics.OOOPhysicalBytes, send)
	senderRaw("lockFiles", &listener.metrics.LockFiles, send)
	sender("unexpectedWhisperFiles", &listener.metrics.UnexpectedWhisperFiles, send)
	sender("index_build_time_ns", &listener.metrics.IndexBuildTimeNS, send)
	sender("realtime_index_dropped", &listener.metrics.RealtimeIndexDropped, send)
	sender("metric_store_index_update_errors", &listener.metrics.MetricStoreIndexUpdateErrors, send)
	senderRaw("metric_store_index_unindexable_names", &listener.metrics.MetricStoreIndexUnindexableNames, send)
	sender("file_scan_time_ns", &listener.metrics.FileScanTimeNS, send)

	sender("query_cache_hit", &listener.metrics.QueryCacheHit, send)
	sender("query_cache_miss", &listener.metrics.QueryCacheMiss, send)
	sender("range_cache_hit", &listener.metrics.RangeCacheHit, send)
	sender("range_cache_miss", &listener.metrics.RangeCacheMiss, send)
	sender("range_cache_values", &listener.metrics.RangeCacheValues, send)

	sender("find_cache_hit", &listener.metrics.FindCacheHit, send)
	sender("find_cache_miss", &listener.metrics.FindCacheMiss, send)

	sender("find_expanded_globs_cache_hit", &listener.metrics.findExpandedGlobsCachedHit, send)
	sender("find_expanded_globs_cache_miss", &listener.metrics.findExpandedGlobsCacheMiss, send)

	sender("render_expanded_globs_cache_hit", &listener.metrics.renderExpandedGlobsCacheHit, send)
	sender("render_expanded_globs_cache_miss", &listener.metrics.renderExpandedGlobsCacheMiss, send)

	sender("inflight_requests_count", &listener.metrics.InflightRequests, send)
	senderRaw("inflight_requests_limit", &listener.MaxInflightRequests, send)
	sender("rejected_too_many_requests", &listener.metrics.RejectedTooManyRequests, send)

	if listener.concurrentIndex {
		senderRaw("trie_index_nodes", &listener.metrics.TrieNodes, send)
		senderRaw("trie_index_files", &listener.metrics.TrieFiles, send)
		senderRaw("trie_index_dirs", &listener.metrics.TrieDirs, send)
		senderRaw("trie_count_nodes_time_ns", &listener.metrics.TrieCountNodesTimeNs, send)
	}
	if listener.isQuotaEnabled() {
		senderRaw("quota_apply_time_ns", &listener.metrics.QuotaApplyTimeNs, send)
		senderRaw("usage_refresh_time_ns", &listener.metrics.UsageRefreshTimeNs, send)
	}

	sender("alloc", &alloc, send)
	sender("total_alloc", &totalAlloc, send)
	sender("num_gc", &numGC, send)
	sender("pause_ns", &pauseNS, send)

	for name, codes := range statusCodes {
		for i := range codes {
			sender(fmt.Sprintf("request_codes.%s.%vxx", name, i+1), &codes[i], send)
		}
	}
	bucketStart := 0
	bucketEnd := 10
	for i := 0; i <= listener.buckets; i++ {
		metricName := fmt.Sprintf("requests_in_%dms_to_%dms", bucketStart, bucketEnd)
		if i == listener.buckets {
			metricName = fmt.Sprintf("requests_in_%dms_to_inf", bucketStart)
		}
		sender(metricName, &listener.timeBuckets[i], send)
		if bucketStart == 0 {
			bucketStart = 1
		}
		bucketStart *= 10
		bucketEnd *= 10
	}

	// Computing response percentiles
	if len(listener.percentiles) > 0 && listener.requestsTimes.TryLock() {
		list := listener.requestsTimes.list
		listener.requestsTimes.list = make([]int64, 0, len(list))
		listener.requestsTimes.Unlock()
		if len(list) == 0 {
			for _, p := range listener.percentiles {
				send(fmt.Sprintf("request_time_%vth_percentile_ns", p), 0)
			}
		} else {
			sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })

			for _, p := range listener.percentiles {
				key := int(float64(p)/100*float64(len(list))) - 1
				if key < 0 {
					key = 0
				}
				send(fmt.Sprintf("request_time_%vth_percentile_ns", p), float64(list[key]))
			}
		}
	}

	// WHY select: avoid potential block
	select {
	case qauMetrics := <-listener.quotaAndUsageMetrics:
		for _, ps := range qauMetrics {
			send(ps.Metric, float64(ps.Data[0].Value))
		}
	default:
	}
}

func (listener *CarbonserverListener) Stop() error {
	listener.stopOnce.Do(func() {
		listener.PauseIndexUpdates()
		if listener.httpServer != nil {
			if listener.stoppedAccepting.Load() {
				listener.waitBusyConns(30 * time.Second)
			}
			shutdownContext, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			err := listener.httpServer.Shutdown(shutdownContext)
			cancel()
			// StopAccepting already closed the listener; that is not a failure.
			if err != nil && !errors.Is(err, net.ErrClosed) {
				listener.logger.Warn("failed to gracefully stop HTTP server", zap.Error(err))
				listener.httpServer.Close()
			}
		}
		if listener.grpcServer != nil {
			gracefulStopped := make(chan struct{})
			go func() {
				listener.grpcServer.GracefulStop()
				close(gracefulStopped)
			}()
			select {
			case <-gracefulStopped:
			case <-time.After(30 * time.Second):
				listener.logger.Warn("timed out stopping gRPC server; forcing shutdown")
				listener.grpcServer.Stop()
				<-gracefulStopped
			}
		}
		listener.serverWG.Wait()
		if listener.promParts != nil {
			listener.promCloseErr = listener.promParts.Close()
		}
		if listener.promHistory != nil {
			listener.promCloseErr = errors.Join(listener.promCloseErr, listener.promHistory.Close())
		}
		if listener.getMetricStore() != nil {
			listener.stopSharedStoreRequests(30 * time.Second)
		}
		if listener.db != nil {
			listener.db.Close()
		}
		if listener.tcpListener != nil {
			listener.tcpListener.Close()
		}
		if listener.grpcListener != nil {
			listener.grpcListener.Close()
		}
	})
	return listener.promCloseErr
}

func removeDirectory(dir string) error {
	// A small safety check, it doesn't cover all the cases, but will help a little bit in case of misconfiguration
	switch strings.TrimSuffix(dir, "/") {
	case "/", "/etc", "/usr", "/bin", "/sbin", "/lib", "/lib64", "/usr/lib", "/usr/lib64", "/usr/bin", "/usr/sbin", "C:", "C:\\":
		return fmt.Errorf("Can't remove system directory: %s", dir)
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()

	files, err := d.Readdirnames(-1)
	if err != nil {
		return err
	}

	for _, f := range files {
		err = os.RemoveAll(filepath.Join(dir, f))
		if err != nil {
			return err
		}
	}

	return nil
}

func (listener *CarbonserverListener) initStatsDB() error {
	var err error
	if listener.internalStatsDir != "" {
		o := &opt.Options{
			Filter: filter.NewBloomFilter(10),
		}

		listener.db, err = leveldb.OpenFile(listener.internalStatsDir, o)
		if err != nil {
			listener.logger.Error("Can't open statistics database",
				zap.Error(err),
			)

			err = removeDirectory(listener.internalStatsDir)
			if err != nil {
				listener.logger.Error("Can't remove old statistics database",
					zap.Error(err),
				)
				return err
			}

			listener.db, err = leveldb.OpenFile(listener.internalStatsDir, o)
			if err != nil {
				listener.logger.Error("Can't recreate statistics database",
					zap.Error(err),
				)
				return err
			}
		}
	}
	return nil
}

func (listener *CarbonserverListener) getPathRateLimiter(path string) *ApiPerPathRatelimiter {
	rl, ok := listener.apiPerPathRatelimiter[path]
	if ok {
		return rl
	}
	return nil
}

func (listener *CarbonserverListener) checkRequestCtx(ctx context.Context) error {
	select {
	case <-ctx.Done():
		switch ctx.Err() {
		case context.DeadlineExceeded:
			listener.prometheus.timeoutRequest()
		case context.Canceled:
			listener.prometheus.cancelledRequest()
		}
		return errors.New("context is done")
	default:
	}
	return nil
}

func (listener *CarbonserverListener) shouldBlockForIndex() bool {
	return listener.NoServiceWhenIndexIsNotReady && listener.v2Catalog.Load() == nil && listener.CurrentFileIndex() == nil
}

func (listener *CarbonserverListener) rateLimitRequest(h http.HandlerFunc) http.HandlerFunc {
	return func(wr http.ResponseWriter, req *http.Request) {
		accepted, locked := listener.beginSharedStoreRequest()
		if !accepted {
			http.Error(wr, "Service unavailable", http.StatusServiceUnavailable)
			return
		}
		defer listener.endSharedStoreRequest(locked)
		ratelimiter := listener.getPathRateLimiter(req.URL.Path)
		// Can't use http.TimeoutHandler here due to supporting per-path timeout
		newTimeout := listener.getPathRateLimiterTimeout(ratelimiter)
		if newTimeout > 0 {
			ctx, cancel := context.WithTimeout(req.Context(), newTimeout)
			defer cancel()
			req = req.WithContext(ctx)
		}

		t0 := time.Now()
		ctx := req.Context()
		accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
			zap.String("handler", "rate_limit"),
			zap.String("url", req.URL.RequestURI()),
			zap.String("peer", req.RemoteAddr),
		))

		if listener.shouldBlockForIndex() && !(listener.canRenderWithoutIndex() && req.URL.Path == "/render/") {
			accessLogger.Error("request denied",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "index not ready"),
				zap.Int("http_code", http.StatusServiceUnavailable),
			)
			http.Error(wr, "Service unavailable (index not ready)", http.StatusServiceUnavailable)
			return
		}

		if ratelimiter != nil {
			if ratelimiter.Enter() != nil {
				http.Error(wr, "Bad request (blocked by api per path rate limiter)", http.StatusBadRequest)
				return
			}
			defer ratelimiter.Exit()

			// why: if the request is already timeout, there is no
			// need to resume execution.
			if listener.checkRequestCtx(ctx) != nil {
				accessLogger.Error("request timeout due to per url rate limiting",
					zap.Duration("runtime_seconds", time.Since(t0)),
					zap.String("reason", "timeout due to per url rate limiting"),
					zap.Int("http_code", http.StatusRequestTimeout),
				)
				http.Error(wr, "Bad request (timeout due to maxInflightRequests)", http.StatusRequestTimeout)
				return
			}
		}

		// TODO: to deprecate as it's replaced by per-path rate limiting?
		//
		// rate limit inflight requests
		inflights := atomic.AddUint64(&listener.metrics.InflightRequests, 1)
		defer atomic.AddUint64(&listener.metrics.InflightRequests, ^uint64(0))
		if listener.MaxInflightRequests > 0 && inflights > listener.MaxInflightRequests {
			atomic.AddUint64(&listener.metrics.RejectedTooManyRequests, 1)

			accessLogger.Error("request denied",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "too many requests"),
				zap.Int("http_code", http.StatusTooManyRequests),
			)
			http.Error(wr, "Bad request (too many requests)", http.StatusTooManyRequests)
			return
		}

		h(wr, req)
	}
}

func (listener *CarbonserverListener) Listen(listen string) error {
	logger := listener.logger

	logger.Info("starting carbonserver",
		zap.String("listen", listen),
		zap.String("whisperData", listener.whisperData),
		zap.Int("maxGlobs", listener.maxGlobs),
		zap.String("scanFrequency", listener.scanFrequency.String()),
	)

	if !listener.hasPromSource() {
		listener.startIndexUpdater()
		listener.initializeCaches()
	}

	carbonserverMux := listener.newHTTPMux()

	tcpAddr, err := net.ResolveTCPAddr("tcp", listen)
	if err != nil {
		return err
	}
	var commit func() error
	if listener.tcpListener, commit, err = listener.bindHTTP(tcpAddr); err != nil {
		return err
	}

	if listener.internalStatsDir != "" {
		err = listener.initStatsDB()
		if err != nil {
			logger.Error("Failed to reinitialize statistics database")
		} else {
			accessTimes := make(map[string]int64)
			iter := listener.db.NewIterator(nil, nil)
			for iter.Next() {
				// Remember that the contents of the returned slice should not be modified, and
				// only valid until the next call to Next.
				key := iter.Key()
				value := iter.Value()

				v, r := binary.Varint(value)
				if r <= 0 {
					logger.Error("Can't parse value",
						zap.String("key", string(key)),
					)
					continue
				}
				accessTimes[string(key)] = v
			}
			iter.Release()
			err = iter.Error()
			if err != nil {
				logger.Info("Error reading from statistics database",
					zap.Error(err),
				)
				listener.db.Close()
				err = removeDirectory(listener.internalStatsDir)
				if err != nil {
					logger.Error("Failed to reinitialize statistics database",
						zap.Error(err),
					)
				} else {
					err = listener.initStatsDB()
					if err != nil {
						logger.Error("Failed to reinitialize statistics database",
							zap.Error(err),
						)
					}
				}
			}
			listener.UpdateMetricsAccessTimes(accessTimes, true)
		}
	}

	if !listener.hasPromSource() {
		// cache cleaners
		go listener.queryCache.ec.StoppableApproximateCleaner(10*time.Second, listener.exitChan)
		if listener.findCacheEnabled {
			go listener.findCache.ec.StoppableApproximateCleaner(60*time.Second, listener.exitChan)
		}
		if listener.globCacheEnabled {
			go listener.globCache.ec.StoppableApproximateCleaner(60*time.Second, listener.exitChan)
		}
	}

	srv := &http.Server{
		Handler:      gziphandler.GzipHandler(carbonserverMux),
		ReadTimeout:  listener.readTimeout,
		IdleTimeout:  listener.idleTimeout,
		WriteTimeout: listener.writeTimeout,
		ConnState:    listener.trackConnState,
	}

	listener.httpServer = srv
	if commit != nil {
		// The old instance answers correctly meanwhile; this one must not
		// accept from the shared socket before it can.
		listener.waitIndexForHandoff()
	}
	listener.serverWG.Add(1)
	go func() {
		defer listener.serverWG.Done()
		if err := srv.Serve(listener.tcpListener); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			listener.logger.Error("HTTP server stopped", zap.Error(err))
		}
	}()
	if commit != nil {
		// Return only after the old instance stopped accepting, so nothing
		// started after Listen (such as intake) can race its frozen reads.
		if err := commit(); err != nil {
			logger.Warn("old instance did not confirm read handoff", zap.Error(err))
		} else {
			logger.Info("took over read listener from stopping instance")
		}
	}

	return nil
}

// handoffIndexWait stays below the stopping instance's offer timeout, after
// which it closes its socket copy and this instance must serve regardless.
const handoffIndexWait = 25 * time.Minute

func (listener *CarbonserverListener) waitIndexForHandoff() {
	if !listener.trieIndex && !listener.trigramIndex {
		return
	}
	started := time.Now()
	for listener.CurrentFileIndex() == nil && time.Since(started) < handoffIndexWait {
		time.Sleep(10 * time.Millisecond)
	}
	listener.logger.Info("index ready for read handoff", zap.Duration("wait", time.Since(started)), zap.Bool("ready", listener.CurrentFileIndex() != nil))
}

// bindHTTP inherits the socket from a stopping instance when one offers it.
// After a declined or failed handoff that instance closes its socket within
// its request drain time, so a busy address is retried for that long.
func (listener *CarbonserverListener) bindHTTP(addr *net.TCPAddr) (*net.TCPListener, func() error, error) {
	if listener.inheritListener == nil {
		ln, err := net.ListenTCP("tcp", addr)
		return ln, nil, err
	}
	inherited, commit, err := listener.inheritListener(addr)
	if err != nil {
		listener.logger.Warn("read listener handoff failed; binding", zap.Error(err))
	}
	if inherited != nil {
		if ln, ok := inherited.(*net.TCPListener); ok {
			return ln, commit, nil
		}
		_ = inherited.Close()
	}
	deadline := time.Now().Add(45 * time.Second)
	for {
		ln, err := net.ListenTCP("tcp", addr)
		if err == nil || !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			return ln, nil, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (listener *CarbonserverListener) startIndexUpdater() {
	if !listener.trigramIndex && !listener.trieIndex {
		return
	}
	if listener.getMetricIndexStore() == nil && listener.scanFrequency == 0 {
		return
	}
	listener.forceScanChan = make(chan struct{}, 1)
	var scanFrequency <-chan time.Time
	if listener.scanFrequency != 0 {
		listener.scanTicker = time.NewTicker(listener.scanFrequency)
		scanFrequency = listener.scanTicker.C
	}
	listener.startFileListUpdater(listener.whisperData, scanFrequency, listener.forceScanChan, listener.exitChan)
	listener.forceScanChan <- struct{}{}
}

func (listener *CarbonserverListener) newHTTPMux() *http.ServeMux {
	mux := http.NewServeMux()
	if listener.hasPromSource() {
		listener.registerPromSelect(mux, listener.promSource)
		mux.HandleFunc(promCachePath, listener.promCacheValidate)
		mux.HandleFunc("GET "+promapi.SelectCapabilitiesPath, listener.promSelectCapabilitiesHandler)
		if listener.promAuxiliaryEnabled {
			listener.registerPromAuxiliary(mux)
		}
		if listener.promOwnerAccounting != nil {
			listener.registerPromOwnerAccounting(mux)
		}
		mux.HandleFunc("GET /ready", listener.promReady)
		return mux
	}
	wrap := func(handler http.HandlerFunc, codes []uint64) http.HandlerFunc {
		return httputil.TrackConnections(httputil.TimeHandler(TraceHandler(listener.rateLimitRequest(handler), statusCodes["combined"], codes, listener.prometheus.request), listener.bucketRequestTimesHTTP))
	}
	mux.HandleFunc("/_internal/capabilities/", wrap(listener.capabilityHandler, statusCodes["capabilities"]))
	mux.HandleFunc("/metrics/find/", wrap(listener.findHandler, statusCodes["find"]))
	mux.HandleFunc("/metrics/list/", wrap(listener.listHandler, statusCodes["list"]))
	mux.HandleFunc("/metrics/list_query/", wrap(listener.listQueryHandler, statusCodes["list"]))
	mux.HandleFunc("/metrics/namespace-hashes/", wrap(listener.namespaceHashesHandler, statusCodes["list"]))
	mux.HandleFunc("/metrics/details/", wrap(listener.detailsHandler, statusCodes["details"]))
	mux.HandleFunc("/render/", wrap(listener.renderHandler, statusCodes["render"]))
	mux.HandleFunc("/info/", wrap(listener.infoHandler, statusCodes["info"]))
	mux.HandleFunc("/forcescan", listener.forceScanHandler)
	mux.HandleFunc("/admin/quota", listener.quotaHandler)
	mux.HandleFunc("/admin/info", listener.adminInfoHandler)
	if listener.v2Admin != nil {
		mux.Handle("/admin/v2/", listener.v2Admin)
	}
	mux.HandleFunc("/robots.txt", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "User-agent: *\nDisallow: /") })
	return mux
}

// RequestFileScan queues a normal file/catalog union scan without waiting.
// A full queue already records a scan after the current one completes.
func (listener *CarbonserverListener) RequestFileScan() {
	select {
	case listener.forceScanChan <- struct{}{}:
	default:
	}
}

func (listener *CarbonserverListener) forceScanHandler(w http.ResponseWriter, _ *http.Request) {
	select {
	case listener.forceScanChan <- struct{}{}:
		w.WriteHeader(http.StatusAccepted)
	case <-time.After(time.Second):
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}

func (listener *CarbonserverListener) quotaHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Add("Content-Type", "text/plain")
	fidx := listener.CurrentFileIndex()
	if fidx == nil || fidx.trieIdx == nil {
		fmt.Fprintf(w, "index doesn't exist.")
		return
	}
	fidx.trieIdx.getQuotaTree(w)
}

func (listener *CarbonserverListener) adminInfoHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Content-Type", "application/json")
	scopes := parseAdminInfoScopes(r.URL.Query().Get("scopes"))
	infos := make(map[string]map[string]interface{})
	for name, callback := range listener.interfalInfoCallbacks {
		if scopes == nil || scopes[name] {
			infos[name] = callback()
		}
	}
	json.NewEncoder(w).Encode(infos)
}

func parseAdminInfoScopes(value string) map[string]bool {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	scopes := make(map[string]bool)
	for _, scope := range strings.Split(value, ",") {
		scopes[strings.TrimSpace(scope)] = true
	}
	return scopes
}

func (listener *CarbonserverListener) initializeCaches() {
	listener.queryCache = newExpireCache(listener.queryCacheSizeMB)
	if listener.findCacheEnabled {
		listener.findCache = newExpireCache(listener.findCacheSizeMB)
	}
	if listener.globCacheEnabled {
		listener.globCache = newExpireCache(listener.globCacheSizeMB)
	}
	listener.timeBuckets = make([]uint64, listener.buckets+1)
}

func (listener *CarbonserverListener) bucketRequestTimesHTTP(req *http.Request, t time.Duration) {
	bucket := listener.bucketRequestTimes(t)
	if bucket >= listener.buckets {
		listener.logger.Info("slow request",
			zap.String("url", req.URL.RequestURI()),
			zap.String("peer", req.RemoteAddr),
		)
	}
}

func (listener *CarbonserverListener) bucketRequestTimesGRPC(payload, peer string, t time.Duration) {
	bucket := listener.bucketRequestTimes(t)
	if bucket >= listener.buckets {
		listener.logger.Info("slow request",
			zap.String("payload", payload),
			zap.String("peer", peer),
		)
	}
}

func (listener *CarbonserverListener) bucketRequestTimes(t time.Duration) int {
	listener.prometheus.duration(t)

	ms := t.Nanoseconds() / int64(time.Millisecond)

	if len(listener.percentiles) > 0 {
		listener.requestsTimes.Lock()
		listener.requestsTimes.list = append(listener.requestsTimes.list, t.Nanoseconds())
		listener.requestsTimes.Unlock()
	}

	bucket := int(math.Log(float64(ms)) * math.Log10E)

	if bucket < 0 {
		bucket = 0
	}

	if bucket < listener.buckets {
		atomic.AddUint64(&listener.timeBuckets[bucket], 1)
	} else {
		// Too big? Increment overflow bucket
		atomic.AddUint64(&listener.timeBuckets[listener.buckets], 1)
	}
	return bucket
}

func extractTrigrams(query string) []trigram.T {
	if len(query) < 3 {
		return nil
	}

	var start int
	var i int

	var trigrams []trigram.T

	for i < len(query) {
		if query[i] == '[' || query[i] == '*' || query[i] == '?' {
			trigrams = trigram.Extract(query[start:i], trigrams)

			if query[i] == '[' {
				for i < len(query) && query[i] != ']' {
					i++
				}
			}

			start = i + 1
		}
		i++
	}

	if start < i {
		trigrams = trigram.Extract(query[start:i], trigrams)
	}

	return trigrams
}

func (listener *CarbonserverListener) RegisterInternalInfoHandler(name string, f func() map[string]interface{}) {
	if listener.interfalInfoCallbacks == nil {
		listener.interfalInfoCallbacks = map[string]func() map[string]interface{}{}
	}
	listener.interfalInfoCallbacks[name] = f
}

type GlobQueryRateLimiter struct {
	pattern             *regexp.Regexp
	maxInflightRequests chan struct{}
}

func NewGlobQueryRateLimiter(pattern string, m uint) (*GlobQueryRateLimiter, error) {
	exp, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}

	return &GlobQueryRateLimiter{pattern: exp, maxInflightRequests: make(chan struct{}, m)}, nil
}

type ApiPerPathRatelimiter struct {
	maxInflightRequests chan struct{}
	timeout             time.Duration
}

func NewApiPerPathRatelimiter(maxInflightRequests uint, timeout time.Duration) *ApiPerPathRatelimiter {
	return &ApiPerPathRatelimiter{
		maxInflightRequests: make(chan struct{}, maxInflightRequests),
		timeout:             timeout,
	}
}

type RatelimiterError string

func (re RatelimiterError) Error() string {
	return string(re)
}

var (
	BlockedRatelimitError = RatelimiterError("blocked by api per path rate limiter")
)

func (a *ApiPerPathRatelimiter) Enter() error {
	if cap(a.maxInflightRequests) == 0 {
		return BlockedRatelimitError
	}

	a.maxInflightRequests <- struct{}{}
	return nil
}

func (a *ApiPerPathRatelimiter) Exit() {
	select {
	case <-a.maxInflightRequests:
	default:
	}
}

func (listener *CarbonserverListener) ListenGRPC(listen string) error {
	var err error
	var grpcAddr *net.TCPAddr
	grpcAddr, err = net.ResolveTCPAddr("tcp", listen)
	if err != nil {
		return err
	}

	listener.grpcListener, err = net.ListenTCP("tcp", grpcAddr)
	if err != nil {
		return err
	}

	var opts []grpc.ServerOption
	opts = append(opts,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    60 * time.Second,
			Timeout: 20 * time.Second,
		}))
	// TODO: make initial window size configurable
	opts = append(opts, grpc.InitialWindowSize(4*1024*1024), grpc.InitialConnWindowSize(4*1024*1024))
	opts = append(opts, grpc.ChainStreamInterceptor(
		grpcutil.StreamServerTimeHandler(listener.bucketRequestTimesGRPC),
		grpcutil.StreamServerStatusMetricHandler(statusCodes, listener.prometheus.request),
		listener.StreamServerRatelimitHandler()), grpc.ChainUnaryInterceptor(
		grpcutil.UnaryServerTimeHandler(listener.bucketRequestTimesGRPC),
		grpcutil.UnaryServerStatusMetricHandler(statusCodes, listener.prometheus.request),
		listener.UnaryServerRatelimitHandler()))
	grpcServer := grpc.NewServer(opts...) //skipcq: GO-S0902
	grpcv2.RegisterCarbonV2Server(grpcServer, listener)
	listener.grpcServer = grpcServer
	listener.serverWG.Add(1)
	go func() {
		defer listener.serverWG.Done()
		if err := grpcServer.Serve(listener.grpcListener); err != nil {
			listener.logger.Error("gRPC server stopped", zap.Error(err))
		}
	}()
	return nil
}

func (listener *CarbonserverListener) getPathRateLimiterTimeout(ratelimiter *ApiPerPathRatelimiter) time.Duration {
	var newTimeout time.Duration
	if listener.requestTimeout > 0 {
		newTimeout = listener.requestTimeout
	}
	if ratelimiter != nil && ratelimiter.timeout > 0 {
		newTimeout = ratelimiter.timeout
	}
	return newTimeout
}

func (listener *CarbonserverListener) UnaryServerRatelimitHandler() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		accepted, locked := listener.beginSharedStoreRequest()
		if !accepted {
			return nil, status.Error(codes.Unavailable, "Service unavailable")
		}
		defer listener.endSharedStoreRequest(locked)
		t0 := time.Now()
		var payload string
		if reqStringer, ok := req.(fmt.Stringer); ok {
			payload = reqStringer.String()
		}
		fullMethodName := info.FullMethod
		ratelimiter := listener.getPathRateLimiter(fullMethodName) // Can't use http.TimeoutHandler here due to supporting per-path timeout
		newTimeout := listener.getPathRateLimiterTimeout(ratelimiter)
		if newTimeout > 0 {
			newCtx, cancel := context.WithTimeout(ctx, newTimeout)
			defer cancel()
			ctx = newCtx
		}

		if err := listener.grpcServerRatelimitHandler(ctx, ratelimiter, payload, t0, false); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func (listener *CarbonserverListener) StreamServerRatelimitHandler() grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		accepted, locked := listener.beginSharedStoreRequest()
		if !accepted {
			return status.Error(codes.Unavailable, "Service unavailable")
		}
		defer listener.endSharedStoreRequest(locked)
		t0 := time.Now()
		fullMethodName := info.FullMethod
		wss := grpcutil.GetWrappedStream(ss)
		ratelimiter := listener.getPathRateLimiter(fullMethodName) // Can't use http.TimeoutHandler here due to supporting per-path timeout
		newTimeout := listener.getPathRateLimiterTimeout(ratelimiter)
		if newTimeout > 0 {
			ctx, cancel := context.WithTimeout(wss.Context(), newTimeout)
			defer cancel()
			wss.SetContext(ctx)
		}

		ctx := wss.Context()
		if err := listener.grpcServerRatelimitHandler(ctx, ratelimiter, wss.Payload(), t0, fullMethodName == "/carbonapi_v2_grpc.CarbonV2/Render"); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func (listener *CarbonserverListener) grpcServerRatelimitHandler(ctx context.Context, ratelimiter *ApiPerPathRatelimiter, payload string, t0 time.Time, nativeRender bool) error {
	var reqPeer string
	if p, ok := peer.FromContext(ctx); ok {
		reqPeer = p.Addr.String()
	}
	accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
		zap.String("handler", "rate_limit"),
		zap.String("payload", payload),
		zap.String("peer", reqPeer),
	))

	if listener.shouldBlockForIndex() && !(nativeRender && listener.canRenderWithoutIndex()) {
		accessLogger.Error("request denied",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "index not ready"),
			zap.Int("grpc_code", int(codes.Unavailable)),
		)
		return status.Error(codes.Unavailable, "Service unavailable (index not ready)")
	}

	if ratelimiter != nil {
		if ratelimiter.Enter() != nil {
			accessLogger.Error("request blocked",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "blocked by api per path rate limiter"),
				zap.Int("grpc_code", int(codes.InvalidArgument)),
			)
			return status.Error(codes.InvalidArgument, "blocked by api per path rate limiter")
		}
		defer ratelimiter.Exit()

		// why: if the request is already timeout, there is no
		// need to resume execution.
		if listener.checkRequestCtx(ctx) != nil {
			accessLogger.Error("request timeout due to per url rate limiting",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "timeout due to per url rate limiting"),
				zap.Int("grpc_code", int(codes.ResourceExhausted)),
			)
			return status.Error(codes.ResourceExhausted, "timeout due to maxInflightRequests")
		}
	}

	// TODO: to deprecate as it's replaced by per-path rate limiting?
	//
	// rate limit inflight requests
	inflights := atomic.AddUint64(&listener.metrics.InflightRequests, 1)
	defer atomic.AddUint64(&listener.metrics.InflightRequests, ^uint64(0))
	if listener.MaxInflightRequests > 0 && inflights > listener.MaxInflightRequests {
		atomic.AddUint64(&listener.metrics.RejectedTooManyRequests, 1)
		accessLogger.Error("request denied",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "too many requests"),
			zap.Int("grpc_code", http.StatusTooManyRequests),
		)
		return status.Error(codes.ResourceExhausted, "too many requests")
	}
	return nil
}

// getWithCache returns the cached value of key or stores the one f computes.
// The entry is sized by the average entry before f runs; sizeOf measures the
// value for later entries.
func getWithCache(logger *zap.Logger, cache expireCache, key string, expire int32, sizeOf func(interface{}) int, f func() (interface{}, error), versions ...int64) (result interface{}, fromCache bool, err error) {
	item := cache.getQueryItem(key, cache.sizes.average(), expire, versions...)
	res, ok := item.FetchOrLock()
	switch {
	case !ok:
		logger.Debug("cache miss")
		result, err = f()
		if err != nil {
			item.StoreAbort()
		} else {
			cache.sizes.add(len(key) + sizeOf(result))
			item.StoreAndUnlock(result)
		}
	case res != nil:
		logger.Debug("cache hit")
		result = res
		fromCache = true
	default:
		// Whenever there are multiple requests approaching for the same records,
		// and the proceeding request gets an error, waiting requests should get an error too.
		err = fmt.Errorf("invalid cache record for the request")
	}
	return
}

// PauseIndexUpdates preserves live read listeners while freezing their catalog
// for graceful shutdown checkpoints. It is a terminal lifecycle operation.
func (listener *CarbonserverListener) PauseIndexUpdates() {
	listener.indexPaused.Store(true)
	listener.indexStopOnce.Do(func() {
		if listener.exitChan != nil {
			close(listener.exitChan)
		}
		listener.indexWorkers.Wait()
		if listener.scanTicker != nil {
			listener.scanTicker.Stop()
		}
	})
}

// SetStartupScanGate delays filesystem reconciliation during pending recovery;
// immutable index reads can already be served while disk history catches up.
func (listener *CarbonserverListener) SetStartupScanGate(gate <-chan struct{}) {
	listener.startupScanGate = gate
}
func (listener *CarbonserverListener) WaitForWarmup() {
	if listener.indexWarmupDone != nil {
		<-listener.indexWarmupDone
	}
}

// SetV2Admin installs v2 administrative control (/admin/v2/) before the HTTP
// listener starts.
func (listener *CarbonserverListener) SetV2Admin(handler http.Handler) {
	listener.v2Admin = handler
}
