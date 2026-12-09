// Package buckyd exposes the buckytools metric-transfer API over the shared
// metric store. The carbon App owns the store lifecycle; Service never opens or
// closes it.
package buckyd

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/phasecpu"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/storecopy"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/go-graphite/go-carbon/internal/whisperpath"
	"github.com/golang-jwt/jwt/v5"
	"github.com/golang/snappy"
	"github.com/grafana/pyroscope-go"
)

const authHeader = "X-Buckyd-Authorization"

const readHeaderTimeout = 10 * time.Second

type Config struct {
	Enabled          bool   `toml:"enabled"`
	Bind             string `toml:"bind"`
	TmpDir           string `toml:"tmpdir"`
	MaxBodyBytes     int64  `toml:"max_body_bytes"`
	MaxTransfers     int    `toml:"max_transfers"`
	CopyMinFreeBytes int64  `toml:"copy-min-free-bytes"`
	// MaxMaintenanceRequests bounds concurrent maintenance requests (archive
	// anchor census and repair), admitted independently of MaxTransfers.
	// Zero selects 2.
	MaxMaintenanceRequests int `toml:"max-maintenance-requests"`
	// MaintenanceWorkers is the number of names one maintenance request
	// prepares concurrently; replies keep request order. Zero selects 8.
	MaintenanceWorkers int `toml:"maintenance-workers"`
	// TransferMaxCompactionDebt, when positive, pauses transfer imports, pulls
	// and deletes (429) while Pebble's compaction-debt estimate exceeds it.
	// Zero (the default) or negative disables the debt check: compaction debt
	// alone is not a throttle signal. Write stalls and L0 close to Pebble's
	// stop-writes threshold always pause. Reloadable with SIGHUP.
	TransferMaxCompactionDebt int64 `toml:"transfer-max-compaction-debt"`
	// Native window publication is scoped to one donor and one exact window.
	// These startup options are for a bounded receiver canary.
	NativeWindowCommit     string `toml:"native-window-commit"`
	NativeWindowSource     string `toml:"native-window-source"`
	NativeWindowFrom       int64  `toml:"native-window-from"`
	NativeWindowUntil      int64  `toml:"native-window-until"`
	NativeWindowMaxRanges  int    `toml:"native-window-max-ranges"`
	NativeWindowMaxSeconds int    `toml:"native-window-max-seconds"`
	JWTSecretFile          string `toml:"auth-jwt-secret-file"`
	// WaitForJWTSecret keeps ingestion running when boot-time secret delivery
	// is late. Management requests return 503 until the file can be loaded.
	WaitForJWTSecret bool     `toml:"wait-for-auth-secret"`
	Node             string   `toml:"node"`
	Hash             string   `toml:"hash"`
	Replicas         int      `toml:"replicas"`
	Nodes            []string `toml:"nodes"`
	// TransferSources lists hosts, besides the ring nodes, that /v1/transfer/pull
	// may fetch from, e.g. the members of another ring during a resize.
	// Reloadable with SIGHUP.
	TransferSources []string `toml:"transfer-sources"`
	ReadMTime       bool     `toml:"mtime"`
	Sparse          bool     `toml:"sparse"`
	Compressed      bool     `toml:"compressed"`
	Backend         string   `toml:"backend"`
	CachePath       string   `toml:"cache_path"`
	Prefix          string   `toml:"prefix"`
	Timeout         int64    `toml:"timeout"`
	Pprof           string   `toml:"pprof"`
	Pyroscope       string   `toml:"pyroscope"`
}

// Node uses buckytools' wire field names and represents HOST[:PORT][=INSTANCE].
type Node struct {
	Server   string
	Port     int
	Instance string
}

type MetricData struct {
	Name           string
	Size           int64
	Mode           int64
	ModTime        int64
	Encoding       int
	StorageVersion string
	Data           []byte `json:"-"`
}

type MetricHealStats struct {
	Download time.Duration
	Dump     time.Duration
	Fill     time.Duration
	Compress time.Duration
	Copy     time.Duration
}

type ACL struct {
	jwt.RegisteredClaims
	Namespaces []string `json:"namespaces"`
	Ops        []string `json:"ops"`
}

type Service struct {
	proofEpoch             string // service lifetime: metadata proofs never cross restarts
	nativeRejectedRequests atomic.Uint64
	nativePullOnce         sync.Once
	nativePullAdmission    chan struct{}
	nativeMu               sync.Mutex
	nativeSources          map[string]*nativeSourceSession
	nativeCreating         map[string]time.Time
	nativeClosing          map[string]*nativeSourceSession
	nativeSourceStopped    bool
	nativeWindow           nativeWindowCanary

	config          Config
	transferSources atomic.Pointer[[]string]
	transferDebt    atomic.Int64
	store           *chunkstore.Store
	whisperIO       *whisperio.Adapter
	secret          []byte
	authPending     atomic.Bool // no handler runs until secret is set; readiness scrapes never enter mu
	server          *http.Server
	listener        net.Listener
	// transferActive counts admitted transfers against transferLimit, which
	// SetMaxTransfers changes live (SIGHUP) without a restart.
	transferActive, transferLimit atomic.Int64
	maintenance                   chan struct{}
	reclaimMu                     sync.Mutex // serializes job transitions with their authorization checks
	transferPool                  sync.Pool
	mu                            sync.Mutex
	handlers                      sync.WaitGroup
	serveErr                      chan error
	nodes                         []Node
	onChange                      func()
	onNativeImport                func(string)
	expirationPolicy              func(string) (string, time.Duration, bool)
	flushTransfer                 func(context.Context, []string) error
	pyroscope                     *pyroscope.Profiler
	pprofServer                   *http.Server
	pprofListener                 net.Listener
	pprofErr                      chan error
	requestContext                context.Context
	requestCancel                 context.CancelFunc
	stopped                       bool
	copyMu                        sync.RWMutex
	storeCopy                     *storecopy.Manager
}

func New(config Config, metricStore *chunkstore.Store) (*Service, error) {
	if metricStore == nil {
		return nil, errors.New("metric store is required")
	}
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	normalizeConfig(&config)
	if err := configureNativeWindow(&config); err != nil {
		return nil, err
	}
	nodes, err := parseNodes(config.Nodes)
	if err != nil {
		return nil, err
	}
	if metricStore.ReadOnly() {
		if config.JWTSecretFile == "" || config.WaitForJWTSecret {
			return nil, errors.New("read-only source requires an available auth-jwt-secret-file")
		}
	} else if err := os.MkdirAll(config.TmpDir, 0750); err != nil {
		return nil, fmt.Errorf("create buckyd temporary directory: %w", err)
	}
	secret, err := readSecret(config.JWTSecretFile)
	waiting := err != nil && config.WaitForJWTSecret && errors.Is(err, os.ErrNotExist)
	if err != nil && !waiting {
		return nil, err
	}
	s := &Service{proofEpoch: rand.Text(), config: config, store: metricStore, whisperIO: whisperio.New(metricStore), secret: secret, maintenance: make(chan struct{}, config.MaxMaintenanceRequests), nodes: nodes}
	s.nativeWindow.deadline = time.Now().Add(time.Duration(config.NativeWindowMaxSeconds) * time.Second)
	s.SetTransferMaxCompactionDebt(config.TransferMaxCompactionDebt)
	s.SetMaxTransfers(config.MaxTransfers)
	s.SetTransferSources(config.TransferSources)
	s.authPending.Store(waiting)
	return s, nil
}

func validateConfig(config Config) error {
	if config.WaitForJWTSecret && config.JWTSecretFile == "" {
		return errors.New("wait-for-auth-secret requires auth-jwt-secret-file")
	}
	if config.CopyMinFreeBytes < 0 {
		return errors.New("copy-min-free-bytes must not be negative")
	}
	if config.MaxMaintenanceRequests < 0 || config.MaxMaintenanceRequests > maxMaintenanceRequests {
		return fmt.Errorf("max-maintenance-requests must be 0..%d (0 selects %d)", maxMaintenanceRequests, defaultMaintenanceRequests)
	}
	if config.MaintenanceWorkers < 0 || config.MaintenanceWorkers > maxAnchorNames {
		return fmt.Errorf("maintenance-workers must be 0..%d (0 selects %d)", maxAnchorNames, defaultMaintenanceWorkers)
	}
	if config.Backend != "" && config.Backend != "shared" {
		return fmt.Errorf("unsupported buckyd backend %q", config.Backend)
	}
	if config.Sparse || config.Compressed || config.ReadMTime {
		return errors.New("sparse, compressed, and mtime options are not supported with shared buckyd storage")
	}
	if config.CachePath != "" || config.Prefix != "" {
		return errors.New("cache_path and prefix are filesystem buckyd options unsupported by shared storage")
	}
	if config.Hash != "" && config.Hash != "carbon" && config.Hash != "fnv1a" && config.Hash != "jump_fnv1a" {
		return fmt.Errorf("unsupported hash %q", config.Hash)
	}
	if config.Replicas < 0 {
		return errors.New("replicas must be positive")
	}
	return nil
}

func normalizeConfig(config *Config) {
	if config.CopyMinFreeBytes == 0 {
		config.CopyMinFreeBytes = 32 << 30
	}
	if config.Hash == "" {
		config.Hash = "carbon"
	}
	if config.Replicas == 0 {
		config.Replicas = 1
	}
	if config.Node == "" {
		config.Node, _ = os.Hostname()
	}
	if config.Timeout == 0 {
		config.Timeout = 3600
	}
	if config.TmpDir == "" {
		config.TmpDir = os.TempDir()
	}
	if config.MaxBodyBytes <= 0 {
		config.MaxBodyBytes = 160 << 20
	}
	if config.MaxTransfers <= 0 {
		config.MaxTransfers = defaultMaxTransfers()
	}
	if config.MaxMaintenanceRequests == 0 {
		config.MaxMaintenanceRequests = defaultMaintenanceRequests
	}
	if config.MaintenanceWorkers == 0 {
		config.MaintenanceWorkers = defaultMaintenanceWorkers
	}
}

func parseNodes(rawNodes []string) ([]Node, error) {
	nodes := make([]Node, 0, len(rawNodes))
	for _, raw := range rawNodes {
		node, err := parseNode(raw)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func readSecret(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read buckyd JWT secret: %w", err)
	}
	secret := strings.TrimSpace(string(b))
	if secret == "" {
		return nil, errors.New("buckyd JWT secret is empty")
	}
	return []byte(secret), nil
}

func parseNode(raw string) (Node, error) {
	var node Node
	parts := strings.SplitN(raw, "=", 2)
	hostPort := parts[0]
	if len(parts) == 2 {
		node.Instance = parts[1]
	}
	host, port, err := net.SplitHostPort(hostPort)
	if err == nil {
		node.Server = host
		node.Port, err = strconv.Atoi(port)
		if err == nil && (node.Port < 0 || node.Port > 65535) {
			err = fmt.Errorf("invalid node port in %q", raw)
		}
		return node, err
	}
	if strings.Count(hostPort, ":") == 1 {
		parts := strings.SplitN(hostPort, ":", 2)
		node.Server = parts[0]
		node.Port, err = strconv.Atoi(parts[1])
		if err == nil && (node.Port < 0 || node.Port > 65535) {
			err = fmt.Errorf("invalid node port in %q", raw)
		}
		return node, err
	}
	if hostPort == "" {
		return Node{}, fmt.Errorf("invalid node %q", raw)
	}
	node.Server = hostPort
	return node, nil
}

func (s *Service) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.server != nil {
		return errors.New("buckyd already started")
	}
	bind := s.config.Bind
	if bind == "" {
		bind = ":4242"
	}
	listener, err := net.Listen("tcp", bind)
	if err != nil {
		return fmt.Errorf("listen buckyd %s: %w", bind, err)
	}
	s.listener = listener
	s.stopped = false
	s.requestContext, s.requestCancel = context.WithCancel(context.Background())
	s.server = newHTTPServer(bind, s.Handler())
	if s.config.Pprof != "" {
		pprofListener, err := net.Listen("tcp", s.config.Pprof)
		if err != nil {
			_ = listener.Close()
			s.listener = nil
			s.server = nil
			return fmt.Errorf("listen buckyd pprof %s: %w", s.config.Pprof, err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
		s.pprofListener = pprofListener
		s.pprofServer = newHTTPServer("", mux)
		s.pprofErr = make(chan error, 1)
		go func(server *http.Server, listener net.Listener, errs chan error) {
			err := server.Serve(listener)
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs <- err
			}
			close(errs)
		}(s.pprofServer, pprofListener, s.pprofErr)
	}
	if s.config.Pyroscope != "" {
		runtime.SetMutexProfileFraction(5)
		runtime.SetBlockProfileRate(5)
		profiler, err := pyroscope.Start(pyroscope.Config{ApplicationName: "buckyd", ServerAddress: s.config.Pyroscope, Logger: nil, ProfileTypes: []pyroscope.ProfileType{pyroscope.ProfileCPU, pyroscope.ProfileAllocObjects, pyroscope.ProfileAllocSpace, pyroscope.ProfileInuseObjects, pyroscope.ProfileInuseSpace, pyroscope.ProfileGoroutines, pyroscope.ProfileMutexCount, pyroscope.ProfileMutexDuration, pyroscope.ProfileBlockCount, pyroscope.ProfileBlockDuration}})
		if err != nil {
			if s.pprofServer != nil {
				_ = s.pprofServer.Close()
				<-s.pprofErr
			}
			_ = listener.Close()
			s.listener = nil
			s.server = nil
			s.pprofServer = nil
			s.pprofListener = nil
			s.pprofErr = nil
			return fmt.Errorf("start buckyd pyroscope: %w", err)
		}
		s.pyroscope = profiler
	}
	s.serveErr = make(chan error, 1)
	serveErr := s.serveErr
	go func(server *http.Server, listener net.Listener, errs chan error) {
		err := server.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
		close(errs)
	}(s.server, listener, serveErr)
	return nil
}

func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: readHeaderTimeout}
}

// SetOnChange installs an immutable callback invoked after a successful
// mutation has committed. It is intended to refresh carbonserver's catalog.
func (s *Service) SetOnChange(callback func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onChange = callback
}

// SetOnNativeImport installs a callback for each committed name in a successful
// native or legacy bulk import, including receipt retries. It queues names without
// waiting for a catalog scan.
func (s *Service) SetOnNativeImport(callback func(string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onNativeImport = callback
}

// SetStoreCopy attaches the App-owned checkpoint input boundary before Start.
func (s *Service) SetStoreCopy(manager *storecopy.Manager) {
	manager.SetMinimumFreeBytes(s.config.CopyMinFreeBytes)
	manager.SetRingIdentity(s.config.Node, s.config.Hash, s.config.Replicas, s.config.Nodes)
	s.storeCopy = manager
}

func (s *Service) StoreCopyActive() bool { return s.storeCopy != nil && s.storeCopy.Active() }

// SetTransferMaxCompactionDebt updates transfer admission without restarting the
// service. A positive limit caps admission on compaction debt; zero or negative
// disables only the debt check. In-flight requests finish under their already
// admitted policy.
func (s *Service) SetTransferMaxCompactionDebt(limit int64) {
	s.transferDebt.Store(limit)
}

// TransferMaxCompactionDebt returns the effective live admission cap.
func (s *Service) TransferMaxCompactionDebt() int64 {
	return s.transferDebt.Load()
}

// storagePressure reports whether transfer writes and reads should back off.
func (s *Service) storagePressure(stats chunkstore.Stats) bool {
	return transferPressure(stats, s.store.TransferL0StopWrites(), s.TransferMaxCompactionDebt(), false)
}

// transferPressure answers whether transfer admission must 429. waiveDebt
// (TransferDebtGuardHeader) skips only the compaction-debt cap: an active
// write stall or L0 close to Pebble's stop-writes threshold always pauses.
func transferPressure(stats chunkstore.Stats, l0StopWrites, debtLimit int64, waiveDebt bool) bool {
	if stats.WriteStallActive || stats.L0Sublevels >= l0StopWrites*3/4 {
		return true
	}
	return !waiveDebt && debtLimit > 0 && stats.CompactionDebt > uint64(debtLimit)
}

func transferDebtGuardOff(r *http.Request) bool {
	return r.Header.Get(chunkstore.TransferDebtGuardHeader) == "off"
}

func (s *Service) changed() {
	s.mu.Lock()
	callback := s.onChange
	s.mu.Unlock()
	if callback != nil {
		callback()
	}
}

// CancelTransfers rejects new work and cancels admitted requests without waiting.
// Call before input handoff; Stop later joins handlers before storage closes.
func (s *Service) CancelTransfers() {
	s.mu.Lock()
	s.stopped = true
	if s.server != nil {
		s.server.SetKeepAlivesEnabled(false)
	}
	if s.requestCancel != nil {
		s.requestCancel()
	}
	s.mu.Unlock()
	if s.store != nil {
		s.store.CancelNativeTransfers()
	}
}

func (s *Service) Stop() error {
	s.CancelTransfers()
	resources := s.takeResources()
	if resources.server == nil {
		s.closeNativeSources()
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := shutdownServer(ctx, resources.server, &s.handlers)
	s.closeNativeSources()
	if s.storeCopy != nil {
		err = firstError(err, s.storeCopy.Close())
	}
	if resources.listener != nil {
		_ = resources.listener.Close()
	}
	err = firstError(err, receiveServeError(resources.serveErr))
	if resources.profiler != nil {
		_ = resources.profiler.Stop()
	}
	if resources.pprofServer != nil {
		_ = resources.pprofServer.Close()
	}
	if resources.pprofListener != nil {
		_ = resources.pprofListener.Close()
	}
	return firstError(err, receiveServeError(resources.pprofErr))
}

type serviceResources struct {
	server        *http.Server
	listener      net.Listener
	serveErr      chan error
	profiler      *pyroscope.Profiler
	pprofServer   *http.Server
	pprofListener net.Listener
	pprofErr      chan error
}

func (s *Service) takeResources() serviceResources {
	s.mu.Lock()
	defer s.mu.Unlock()
	resources := serviceResources{
		server: s.server, listener: s.listener, serveErr: s.serveErr,
		profiler: s.pyroscope, pprofServer: s.pprofServer,
		pprofListener: s.pprofListener, pprofErr: s.pprofErr,
	}
	s.stopped = true
	s.server = nil
	s.listener = nil
	s.serveErr = nil
	s.pyroscope = nil
	s.pprofServer = nil
	s.pprofListener = nil
	s.pprofErr = nil
	return resources
}

func shutdownServer(ctx context.Context, server *http.Server, handlers *sync.WaitGroup) error {
	err := server.Shutdown(ctx)
	if err != nil {
		_ = server.Close()
	}
	done := make(chan struct{})
	go func() { handlers.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		if err == nil {
			err = ctx.Err()
		}
		_ = server.Close()
		<-done
	}
	return err
}

func receiveServeError(errs chan error) error {
	if errs == nil {
		return nil
	}
	if err, ok := <-errs; ok {
		return err
	}
	return nil
}

func firstError(current, candidate error) error {
	if current == nil {
		return candidate
	}
	return current
}
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	if s.store != nil && s.store.ReadOnly() {
		mux.HandleFunc("/info/", s.sourceInfo)
		mux.HandleFunc("/render/", s.sourceFetch)
	}
	mux.HandleFunc("/metrics", s.list)
	mux.HandleFunc("/metrics/", s.metric)
	mux.HandleFunc(deleteBatchEndpoint, s.deleteBatch)
	mux.HandleFunc("/hashring", s.hashring)
	mux.HandleFunc(storecopy.Endpoint, s.copyHandler)
	mux.HandleFunc(storecopy.Endpoint+"/", s.copyHandler)
	mux.HandleFunc("/v1/transfer/", s.bulk)
	mux.HandleFunc("/v1/native/", s.native)
	mux.HandleFunc("/v1/activity-backfill", s.activityBackfill)
	mux.HandleFunc("/v1/expiration/evidence", s.expirationEvidence)
	mux.HandleFunc("/v1/maintenance/archive-anchors", s.archiveAnchors)
	mux.HandleFunc("/v1/maintenance/sidecars", s.sidecars)
	mux.HandleFunc("/v1/maintenance/reclaim-orphans", s.reclaimOrphans)
	mux.HandleFunc("/v1/maintenance/mutation-proofs", s.mutationProofs)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		phasecpu.Set(phasecpu.Buckyd)
		defer phasecpu.Set(phasecpu.Other)
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			w.Header().Set("Connection", "close")
			w.Header().Set("Retry-After", "1")
			http.Error(w, "buckyd is stopping; retry after restart", http.StatusServiceUnavailable)
			return
		}
		// A missing secret must never select the legacy unauthenticated path.
		// Each management request retries delivery; publication under mu happens
		// before the first handler, after which the secret is immutable.
		if s.authPending.Load() {
			secret, err := readSecret(s.config.JWTSecretFile)
			if err != nil {
				s.mu.Unlock()
				w.Header().Set("Retry-After", "1")
				http.Error(w, "buckyd authentication secret is not ready", http.StatusServiceUnavailable)
				return
			}
			s.secret = secret
			s.authPending.Store(false)
		}
		if s.requestContext == nil {
			s.requestContext, s.requestCancel = context.WithCancel(context.Background())
		}
		serviceCtx := s.requestContext
		ctx, cancel := context.WithCancel(r.Context())
		cancelDone := make(chan struct{})
		stop := context.AfterFunc(serviceCtx, func() {
			defer close(cancelDone)
			cancel()
			// Request cancellation alone cannot unblock an upload's Body.Read or a
			// blocked socket write. Allow a short window for a retryable error reply.
			controller := http.NewResponseController(w)
			_ = controller.SetReadDeadline(time.Now())
			_ = controller.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		})
		s.handlers.Add(1)
		s.mu.Unlock()
		defer s.handlers.Done()
		defer cancel()
		defer func() {
			if !stop() {
				<-cancelDone
			}
		}()
		if s.store != nil && s.store.ReadOnly() {
			if err := s.allowedRoot("read", r); err != nil {
				writeError(w, err, http.StatusForbidden)
				return
			}
			if !readOnlySourceRoute(r) {
				http.Error(w, "read-only source", http.StatusMethodNotAllowed)
				return
			}
		}
		mux.ServeHTTP(&restartResponse{ResponseWriter: w, ctx: serviceCtx}, r.WithContext(ctx))
	})
}

// AuthSecretReady is false while management requests are unavailable because
// the configured secret has not been delivered. The next request retries it.
func (s *Service) AuthSecretReady() bool {
	return !s.authPending.Load()
}

func (s *Service) allowed(metric, op string, r *http.Request) error {
	if len(s.secret) == 0 {
		return nil
	}
	claims, err := s.authorizationClaims(r)
	if err != nil {
		return err
	}
	return claims.allows(metric, op)
}

// allows checks one metric against already verified claims.
func (claims *ACL) allows(metric, op string) error {
	ns := false
	for _, pattern := range claims.Namespaces {
		match, e := filepath.Match(pattern, metric)
		if e != nil {
			return e
		}
		if match {
			ns = true
			break
		}
	}
	if !ns {
		return errors.New("token has no access to metric")
	}
	for _, grant := range claims.Ops {
		if grant == "*" || grant == op {
			return nil
		}
	}
	return fmt.Errorf("token lacks %s permission", op)
}
func (s *Service) authorizationClaims(r *http.Request) (*ACL, error) {
	token, err := jwt.ParseWithClaims(r.Header.Get(authHeader), &ACL{}, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("unexpected JWT signing method")
		}
		return s.secret, nil
	})
	if err != nil {
		return nil, err
	}
	claims, ok := token.Claims.(*ACL)
	if !ok || !token.Valid {
		return nil, errors.New("token not valid")
	}
	return claims, nil
}

func (s *Service) allowedRoot(op string, r *http.Request) error {
	if len(s.secret) == 0 {
		return nil
	}
	claims, err := s.authorizationClaims(r)
	if err != nil {
		return err
	}
	root := false
	for _, namespace := range claims.Namespaces {
		if namespace == "*" {
			root = true
		}
	}
	if !root {
		return errors.New("bulk operation requires the explicit root namespace")
	}
	for _, grant := range claims.Ops {
		if grant == "*" || grant == op {
			return nil
		}
	}
	return fmt.Errorf("token lacks %s permission", op)
}

func version(m chunkstore.Metadata) string {
	return fmt.Sprintf("%d:%d:%d", m.ID, m.Generation, m.Revision)
}
func stat(m chunkstore.Metadata) MetricData {
	size := int64(16 + 12*len(m.Retentions))
	for _, r := range m.Retentions {
		size += int64(r.NumberOfPoints()) * 12
	}
	return MetricData{Name: m.Name, Size: size, Mode: 0644, ModTime: 0, StorageVersion: version(m)}
}
func writeError(w http.ResponseWriter, err error, status int) { http.Error(w, err.Error(), status) }

func bodyErrorStatus(err error) int {
	var limit *http.MaxBytesError
	if errors.As(err, &limit) || errors.Is(err, chunkstore.ErrTransferLimit) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}

func (s *Service) list(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "POST" {
		writeError(w, errors.New("bad request method"), http.StatusMethodNotAllowed)
		return
	}
	if err := s.allowedRoot("read", r); err != nil {
		writeError(w, err, 403)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeError(w, err, bodyErrorStatus(err))
		return
	}
	filter, err := listFilter(r)
	if err != nil {
		writeError(w, err, http.StatusBadRequest)
		return
	}
	names, err := s.listNames(r.Context(), r.FormValue("prefix"), r.FormValue("after"), filter)
	if err != nil {
		writeError(w, err, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(names)
}

type metricFilter struct {
	pattern *regexp.Regexp
	names   map[string]struct{}
}

func listFilter(r *http.Request) (metricFilter, error) {
	filter := metricFilter{}
	if pattern := r.FormValue("regex"); pattern != "" {
		compiled, err := regexp.Compile(pattern)
		if err != nil {
			return metricFilter{}, err
		}
		filter.pattern = compiled
	}
	if raw := r.FormValue("list"); raw != "" {
		var names []string
		if err := json.Unmarshal([]byte(raw), &names); err != nil {
			return metricFilter{}, err
		}
		filter.names = make(map[string]struct{}, len(names))
		for _, name := range names {
			filter.names[name] = struct{}{}
		}
	}
	return filter, nil
}

func (s *Service) listNames(ctx context.Context, prefix, after string, filter metricFilter) ([]string, error) {
	names := make([]string, 0)
	for {
		page, err := s.store.ListTransferNames(ctx, prefix, after, 10000)
		if err != nil {
			return nil, err
		}
		for _, name := range page {
			if filter.matches(name) {
				names = append(names, name)
			}
		}
		if len(page) < 10000 {
			return names, nil
		}
		after = page[len(page)-1]
	}
}

func (f metricFilter) matches(name string) bool {
	if f.pattern != nil && !f.pattern.MatchString(name) {
		return false
	}
	if f.names == nil {
		return true
	}
	_, ok := f.names[name]
	return ok
}

func (s *Service) metric(w http.ResponseWriter, r *http.Request) {
	s.copyMu.RLock()
	defer s.copyMu.RUnlock()
	if r.Method != http.MethodGet && r.Method != http.MethodHead && s.storeCopy != nil && s.storeCopy.Active() {
		writeError(w, errors.New("administrative metric mutations are fenced by whole-store copy"), http.StatusConflict)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/metrics/")
	if name == "" || strings.Contains(name, "/") {
		writeError(w, errors.New("metric name missing"), 400)
		return
	}
	op := map[string]string{"HEAD": "read", "GET": "read", "POST": "update", "PUT": "replace", "DELETE": "delete"}[r.Method]
	if op == "" {
		writeError(w, errors.New("bad request method"), http.StatusMethodNotAllowed)
		return
	}
	if err := s.allowed(name, op, r); err != nil {
		writeError(w, err, 403)
		return
	}
	if (r.Method == http.MethodPost || r.Method == http.MethodPut) && s.store.IncrementalSource() != "" {
		// Continuation state cannot be replaced by flattened Whisper imports.
		// Reject before receiving a body; the store retains the same fence.
		writeError(w, errors.New("flattened transfers are unsupported during incremental migration"), http.StatusConflict)
		return
	}
	switch r.Method {
	case "HEAD":
		s.head(w, r, name)
	case "GET":
		s.get(w, r, name)
	case "POST":
		s.receive(w, r, name, false)
	case "PUT":
		s.receive(w, r, name, true)
	case "DELETE":
		s.delete(w, r, name)
	}
}
func (s *Service) head(w http.ResponseWriter, r *http.Request, name string) {
	m, err := s.store.Metadata(r.Context(), name)
	if err != nil {
		writeError(w, err, 404)
		return
	}
	b, _ := json.Marshal(stat(m))
	w.Header().Set("X-Metric-Stat", string(b))
	w.Header().Set("X-Storage-Version", version(m))
	w.WriteHeader(200)
}
func (s *Service) get(w http.ResponseWriter, r *http.Request, name string) {
	if !s.acquireTransfer() {
		writeError(w, errors.New("too many concurrent transfers"), 429)
		return
	}
	defer s.releaseTransfer()
	snapshot, err := s.store.Snapshot(r.Context(), name)
	if err != nil {
		writeError(w, err, 404)
		return
	}
	file, err := s.createTemp("buckyd-export-*.wsp")
	if err != nil {
		writeError(w, err, 500)
		return
	}
	path := file.Name()
	_ = file.Close()
	if err := os.Remove(path); err != nil {
		writeError(w, err, 500)
		return
	}
	defer os.Remove(path)
	if err := s.whisperIO.ExportSnapshot(r.Context(), snapshot, path); err != nil {
		writeError(w, err, 500)
		return
	}
	m := stat(snapshot.Metadata)
	info, err := os.Stat(path)
	if err != nil {
		writeError(w, err, 500)
		return
	}
	m.Size = info.Size()
	b, _ := json.Marshal(m)
	w.Header().Set("X-Metric-Stat", string(b))
	w.Header().Set("X-Storage-Version", version(snapshot.Metadata))
	servePath := path
	if strings.Contains(r.Header.Get("Accept-Encoding"), "snappy") {
		w.Header().Set("Content-Encoding", "snappy")
		compressed, err := s.createTemp("buckyd-snappy-*.wsp")
		if err != nil {
			writeError(w, err, 500)
			return
		}
		defer os.Remove(compressed.Name())
		source, err := os.Open(path)
		if err == nil {
			writer := snappy.NewBufferedWriter(compressed)
			_, err = io.Copy(writer, source)
			closeErr := writer.Close()
			if err == nil {
				err = closeErr
			}
			_ = source.Close()
		}
		closeErr := compressed.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			writeError(w, err, 500)
			return
		}
		servePath = compressed.Name()
	}
	serve, err := os.Open(servePath)
	if err != nil {
		writeError(w, err, 500)
		return
	}
	defer serve.Close()
	http.ServeContent(w, r, name, time.Time{}, serve)
}
func (s *Service) receive(w http.ResponseWriter, r *http.Request, name string, replace bool) {
	if !s.acquireTransfer() {
		writeError(w, errors.New("too many concurrent transfers"), http.StatusTooManyRequests)
		return
	}
	defer s.releaseTransfer()
	if r.URL.Query().Get("fetch_offload") == "true" {
		s.offload(w, r, name, replace)
		return
	}
	path, cleanup, ok := s.receiveFile(w, r)
	if !ok {
		return
	}
	defer cleanup()
	s.commitImport(r.Context(), w, name, path, replace)
}

func (s *Service) acquireTransfer() bool {
	for {
		active := s.transferActive.Load()
		if active >= s.transferLimit.Load() {
			return false
		}
		if s.transferActive.CompareAndSwap(active, active+1) {
			return true
		}
	}
}

func (s *Service) releaseTransfer() { s.transferActive.Add(-1) }

func defaultMaxTransfers() int { return maxTransfersFor(runtime.NumCPU()) }

// maxTransfersFor is the max_transfers default: at least 128, and one per CPU
// on larger hosts. A transfer spends most of its time on Pebble reads, the
// network and the importer's commit path rather than on its own CPU, so a cap
// derived from the CPU count (16-64) throttled copies while the host was idle.
// The store's own guards still pause admission under real pressure: write
// stalls, L0 close to the stop-writes threshold and free memory.
func maxTransfersFor(cpus int) int { return max(128, cpus) }

// SetMaxTransfers changes the concurrent transfer cap live; zero or negative
// selects the CPU-derived default. Lowering it admits nothing new until the
// active count drains below the new cap; running transfers are not cut.
func (s *Service) SetMaxTransfers(limit int) {
	if limit <= 0 {
		limit = defaultMaxTransfers()
	}
	s.transferLimit.Store(int64(limit))
}

// MaxTransfers returns the effective live concurrent transfer cap.
func (s *Service) MaxTransfers() int { return int(s.transferLimit.Load()) }

func (s *Service) createTemp(pattern string) (*os.File, error) {
	return whisperpath.Create(s.config.TmpDir, 0750, func() (*os.File, error) {
		return os.CreateTemp(s.config.TmpDir, pattern)
	})
}

func (s *Service) receiveFile(w http.ResponseWriter, r *http.Request) (string, func(), bool) {
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodyBytes)
	file, err := s.createTemp("buckyd-import-*.wsp")
	if err != nil {
		writeError(w, err, 500)
		return "", nil, false
	}
	path := file.Name()
	cleanup := func() { _ = file.Close(); _ = os.Remove(path) }
	reader := io.Reader(r.Body)
	if encoding := r.Header.Get("Content-Encoding"); encoding == "snappy" {
		reader = snappy.NewReader(reader)
	} else if encoding != "" && encoding != "identity" {
		writeError(w, errors.New("unsupported content encoding"), 400)
		cleanup()
		return "", nil, false
	}
	n, copyErr := io.Copy(file, io.LimitReader(reader, s.config.MaxBodyBytes+1))
	var limit *http.MaxBytesError
	if n > s.config.MaxBodyBytes || errors.As(copyErr, &limit) {
		writeError(w, errors.New("request body exceeds limit"), http.StatusRequestEntityTooLarge)
		cleanup()
		return "", nil, false
	}
	if copyErr != nil {
		writeError(w, copyErr, http.StatusBadRequest)
		cleanup()
		return "", nil, false
	}
	if header := r.Header.Get("X-Metric-Stat"); header != "" {
		var remote MetricData
		if err := json.Unmarshal([]byte(header), &remote); err != nil || remote.Size != n {
			writeError(w, errors.New("metric stat does not match request body"), 400)
			cleanup()
			return "", nil, false
		}
	}
	if err := file.Close(); err != nil {
		writeError(w, err, 500)
		cleanup()
		return "", nil, false
	}
	return path, cleanup, true
}

func (s *Service) commitImport(ctx context.Context, w http.ResponseWriter, name, path string, replace bool) {
	m, err := s.importFile(ctx, name, path, replace)
	if err != nil {
		writeImportError(w, err)
		return
	}
	w.Header().Set("X-Storage-Version", version(m))
	s.changed()
	writeHealStats(w)
}

func (s *Service) importFile(ctx context.Context, name, path string, replace bool) (chunkstore.Metadata, error) {
	if replace {
		return s.whisperIO.ImportWSP(ctx, name, path, true)
	}
	return s.whisperIO.FillWSP(ctx, name, path)
}

func writeImportError(w http.ResponseWriter, err error) {
	if err != nil {
		if errors.Is(err, chunkstore.ErrConflict) {
			writeError(w, err, 409)
		} else {
			writeError(w, err, 500)
		}
	}
}

// offload copies one authorized metric through the same GET/POST wire format.
// Compatibility with buckytools uses a locally minted read token for the
// inter-buckyd GET; the caller is authorized only for the destination update.
func (s *Service) offload(w http.ResponseWriter, r *http.Request, name string, replace bool) {
	response, remote, ok := s.fetchOffload(w, r, name)
	if !ok {
		return
	}
	defer response.Body.Close()
	path, cleanup, ok := s.offloadFile(w, response, remote)
	if !ok {
		return
	}
	defer cleanup()
	s.commitImport(r.Context(), w, name, path, replace)
}

func (s *Service) fetchOffload(w http.ResponseWriter, r *http.Request, name string) (*http.Response, MetricData, bool) {
	request, err := s.newOffloadRequest(r, name)
	if err != nil {
		writeError(w, err, http.StatusBadRequest)
		return nil, MetricData{}, false
	}
	response, err := offloadClient.Do(request)
	if err != nil {
		writeError(w, fmt.Errorf("offload request: %w", err), http.StatusBadGateway)
		return nil, MetricData{}, false
	}
	remote, status, err := s.validateOffloadResponse(response)
	if err != nil {
		response.Body.Close()
		writeError(w, err, status)
		return nil, MetricData{}, false
	}
	return response, remote, true
}

func (s *Service) newOffloadRequest(r *http.Request, name string) (*http.Request, error) {
	server, source := r.FormValue("server"), r.FormValue("metric")
	if source == "" {
		source = name
	}
	if server == "" {
		return nil, errors.New("offload server missing")
	}
	u := url.URL{Scheme: "http", Host: server, Path: "/metrics/" + source}
	request, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	if len(s.secret) > 0 {
		signed, err := s.offloadToken(source)
		if err != nil {
			return nil, err
		}
		request.Header.Set(authHeader, signed)
	}
	request.Header.Set("Accept-Encoding", "snappy")
	return request, nil
}

var offloadClient = &http.Client{
	Timeout: 30 * time.Second,
	// The source is supplied by the caller; keep its token on that request.
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (s *Service) validateOffloadResponse(response *http.Response) (MetricData, int, error) {
	if response.StatusCode == http.StatusNotFound {
		return MetricData{}, http.StatusNotFound, errors.New("offload source metric not found")
	}
	if response.StatusCode != http.StatusOK {
		return MetricData{}, http.StatusBadGateway, fmt.Errorf("offload source returned %s", response.Status)
	}
	var remote MetricData
	if err := json.Unmarshal([]byte(response.Header.Get("X-Metric-Stat")), &remote); err != nil {
		return MetricData{}, http.StatusBadGateway, errors.New("offload source missing metric stat")
	}
	if remote.Size < 0 {
		return MetricData{}, http.StatusBadGateway, errors.New("offload source has a negative size")
	}
	if remote.Size > s.config.MaxBodyBytes {
		return MetricData{}, http.StatusRequestEntityTooLarge, errors.New("offload source exceeds body limit")
	}
	return remote, http.StatusOK, nil
}

func (s *Service) offloadFile(w http.ResponseWriter, response *http.Response, remote MetricData) (string, func(), bool) {
	reader, ok := offloadReader(w, response)
	if !ok {
		return "", nil, false
	}
	file, err := s.createTemp("buckyd-offload-*.wsp")
	if err != nil {
		writeError(w, err, http.StatusInternalServerError)
		return "", nil, false
	}
	path := file.Name()
	cleanup := func() { _ = file.Close(); _ = os.Remove(path) }
	n, err := io.Copy(file, io.LimitReader(reader, s.config.MaxBodyBytes+1))
	closeErr := file.Close()
	if n > s.config.MaxBodyBytes {
		cleanup()
		writeError(w, errors.New("offload body exceeds limit"), http.StatusRequestEntityTooLarge)
		return "", nil, false
	}
	if err != nil || closeErr != nil || n != remote.Size {
		cleanup()
		writeError(w, errors.New("offload body does not match metric stat"), http.StatusBadRequest)
		return "", nil, false
	}
	return path, cleanup, true
}

func offloadReader(w http.ResponseWriter, response *http.Response) (io.Reader, bool) {
	if encoding := response.Header.Get("Content-Encoding"); encoding == "snappy" {
		return snappy.NewReader(response.Body), true
	} else if encoding != "" && encoding != "identity" {
		writeError(w, errors.New("unsupported offload content encoding"), http.StatusBadRequest)
		return nil, false
	}
	return response.Body, true
}

func writeHealStats(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(MetricHealStats{})
}

func (s *Service) offloadToken(metric string) (string, error) {
	// ACL namespaces are glob patterns; quote metacharacters to grant one metric.
	pattern := strings.NewReplacer("\\", "\\\\", "*", "\\*", "?", "\\?", "[", "\\[").Replace(metric)
	return jwt.NewWithClaims(jwt.SigningMethodHS256, ACL{
		RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(5 * time.Minute))},
		Namespaces:       []string{pattern},
		Ops:              []string{"read"},
	}).SignedString(s.secret)
}
func (s *Service) delete(w http.ResponseWriter, r *http.Request, name string) {
	m, err := s.store.Metadata(r.Context(), name)
	if err != nil {
		writeError(w, err, 404)
		return
	}
	if expected := r.URL.Query().Get("version"); expected != "" && expected != version(m) {
		writeError(w, errors.New("storage version conflict"), 409)
		return
	}
	if err := s.store.DeleteIfUnchanged(r.Context(), name, m); err != nil {
		if errors.Is(err, chunkstore.ErrConflict) {
			writeError(w, err, 409)
		} else {
			writeError(w, err, 500)
		}
		return
	}
	s.changed()
	w.WriteHeader(http.StatusOK)
}
func (s *Service) hashring(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		writeError(w, errors.New("bad request method"), http.StatusMethodNotAllowed)
		return
	}
	// Keep discovery unauthenticated for compatibility with standalone buckyd.
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Name     string
		Nodes    []Node
		Algo     string
		Replicas int
	}{s.config.Node, s.nodes, s.config.Hash, s.config.Replicas})
}

// SetTransferFlush is installed before Start; it persists only queued names
// through the app's existing persister before exporting committed raw bytes.
func (s *Service) SetTransferFlush(flush func(context.Context, []string) error) {
	s.flushTransfer = flush
}

// Preserve streaming and ResponseController support. Once a stream has started,
// cancellation cuts it short; before headers, return an explicit retryable status.
type restartResponse struct {
	http.ResponseWriter
	ctx   context.Context
	wrote bool
}

func (w *restartResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *restartResponse) WriteHeader(code int) {
	if w.wrote {
		return
	}
	w.wrote = true
	if w.ctx.Err() != nil {
		code = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *restartResponse) Write(p []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}
func (w *restartResponse) Flush() {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}
