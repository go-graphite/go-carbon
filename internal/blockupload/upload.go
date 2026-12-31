// Package blockupload serves the Mimir TSDB block upload protocol.
package blockupload

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/oklog/ulid/v2"
)

const Path = "/api/v1/upload/block/"

const (
	stateUploading  = "uploading"
	stateValidating = "validating"
	stateFailed     = "failed"
	stateComplete   = "complete"
	finishMarker    = "finish-tenant"
)

type result struct {
	Result string `json:"result"`
	Error  string `json:"error,omitempty"`
}

type Server struct {
	root      string
	tenants   map[string]struct{}
	cutovers  map[string]int64
	retention time.Duration
	ctx       context.Context
	cancel    context.CancelFunc
	now       func() time.Time
	sink      Sink

	seed   maphash.Seed
	blocks [64]sync.Mutex
	mu     sync.Mutex
	active string // at most one validation, as in the default compactor
	worker sync.WaitGroup
}

// Sink publishes a fully staged TSDB block. Published must report only
// commits visible to the reader.
type Sink interface {
	Published(tenant, block string) bool
	Publish(ctx context.Context, tenant, source string) error
}

// New requires an explicit set of tenants. The caller owns the listener and
// calls Close before closing the sink.
func New(root string, retention time.Duration, tenants []string, cutovers map[string]int64, sink Sink) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	allowed := make(map[string]struct{}, len(tenants))
	for _, tenant := range tenants {
		allowed[tenant] = struct{}{}
	}
	return &Server{
		root:      filepath.Join(root, "prometheus", "uploads"),
		retention: retention, tenants: allowed, cutovers: cutovers, sink: sink,
		ctx: ctx, cancel: cancel, now: time.Now, seed: maphash.MakeSeed(),
	}
}

func tenantDirectory(tenant string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(tenant)))
}

// Close stops validation before the caller closes the live part reader.
func (s *Server) Close() {
	s.mu.Lock()
	s.cancel()
	s.mu.Unlock()
	s.worker.Wait()
}

// Resume restarts an accepted finish after the sink reloads its commits.
func (s *Server) Resume() error {
	base := s.root
	tenants, err := os.ReadDir(base)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var pending, pendingTenant string
	for _, tenant := range tenants {
		if !tenant.IsDir() {
			continue
		}
		dir := filepath.Join(base, tenant.Name())
		blocks, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, block := range blocks {
			if !block.IsDir() {
				continue
			}
			path := filepath.Join(dir, block.Name())
			raw, err := os.ReadFile(filepath.Join(path, finishMarker))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			id, err := ulid.ParseStrict(block.Name())
			owner := string(raw)
			if err != nil || id.String() != block.Name() || owner == "" || tenantDirectory(owner) != tenant.Name() {
				return fmt.Errorf("invalid finish marker in %s", path)
			}
			state, err := s.state(owner, block.Name(), path)
			if err != nil {
				return err
			}
			switch state.Result {
			case stateComplete:
				s.removeStaging(path)
			case stateFailed:
				// The error is already durable.
			case stateUploading:
				if pending != "" {
					return errors.New("multiple accepted Prometheus uploads")
				}
				pending, pendingTenant = path, owner
			default:
				return fmt.Errorf("missing metadata for accepted upload %s", path)
			}
		}
	}
	if pending != "" {
		s.mu.Lock()
		s.launch(pendingTenant, pending, s.blockLock(pending))
		s.mu.Unlock()
	}
	return nil
}

func (s *Server) blockLock(dir string) *sync.Mutex {
	return &s.blocks[maphash.String(s.seed, dir)%uint64(len(s.blocks))]
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, prefix := strings.CutPrefix(r.URL.Path, Path)
	idText, action, split := strings.Cut(rest, "/")
	if !prefix || !split || idText == "" {
		http.NotFound(w, r)
		return
	}
	method := http.MethodPost
	switch action {
	case "check":
		method = http.MethodGet
	case "start", "files", "finish":
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != method {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	tenant, status, message := uploadTenant(r)
	if status != 0 {
		http.Error(w, message, status)
		return
	}
	id, err := ulid.Parse(idText)
	if err != nil {
		http.Error(w, "invalid block ID", http.StatusBadRequest)
		return
	}
	if _, ok := s.tenants[tenant]; !ok {
		http.Error(w, "block upload is disabled", http.StatusBadRequest)
		return
	}
	var filename string
	if action == "files" {
		filename = r.URL.Query().Get("path")
		var message string
		switch {
		case filename == "":
			message = "missing or invalid file path"
		case filepath.Base(filename) == "meta.json":
			message = "meta.json is not allowed"
		case !validBlockFile(filename):
			message = fmt.Sprintf("invalid path: %q", filename)
		case r.ContentLength == 0:
			message = "file cannot be empty"
		}
		if message != "" {
			http.Error(w, message, http.StatusBadRequest)
			return
		}
	}
	dir := filepath.Join(s.root, tenantDirectory(tenant), id.String())
	lock := s.blockLock(dir)
	lock.Lock()
	defer lock.Unlock()
	state, err := s.state(tenant, id.String(), dir)
	if err != nil {
		s.internalError(w, err)
		return
	}
	if action == "check" {
		if state.Result == "" {
			http.Error(w, "block doesn't exist", http.StatusNotFound)
			return
		}
		raw, _ := json.Marshal(state)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
		return
	}
	switch state.Result {
	case stateComplete:
		http.Error(w, "block already exists", http.StatusConflict)
		return
	case stateValidating:
		http.Error(w, "block validation in progress", http.StatusBadRequest)
		return
	case stateFailed:
		http.Error(w, "block validation failed", http.StatusBadRequest)
		return
	case "":
		if action != "start" {
			http.Error(w, "block upload not started", http.StatusNotFound)
			return
		}
	}
	switch action {
	case "start":
		s.start(w, r, id, tenant, dir)
	case "files":
		s.file(w, r, dir, filename)
	case "finish":
		s.finish(w, tenant, dir, lock)
	}
}

func (s *Server) state(tenant, id, dir string) (result, error) {
	s.mu.Lock()
	validating := s.active == dir
	s.mu.Unlock()
	if validating {
		return result{Result: stateValidating}, nil
	}
	if s.sink.Published(tenant, id) {
		return result{Result: stateComplete}, nil
	}
	failure, err := os.ReadFile(filepath.Join(dir, "validation-error"))
	if err == nil {
		return result{Result: stateFailed, Error: string(failure)}, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return result{}, err
	}
	_, err = os.Stat(filepath.Join(dir, "meta.json"))
	if errors.Is(err, os.ErrNotExist) {
		return result{}, nil
	}
	return result{Result: stateUploading}, err
}

func (s *Server) start(w http.ResponseWriter, r *http.Request, id ulid.ULID, tenant, dir string) {
	raw, ok := readMetadata(w, r, id, s.now(), s.retention, s.cutovers[tenant])
	if !ok {
		return
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		s.internalError(w, err)
		return
	}
	for _, ancestor := range []string{dir, filepath.Dir(dir), filepath.Dir(filepath.Dir(dir)), filepath.Dir(s.root)} {
		if err := syncDirectory(ancestor); err != nil {
			s.internalError(w, err)
			return
		}
	}
	if err := stageFile(dir, "meta.json", bytes.NewReader(raw), -1); err != nil {
		s.internalError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) file(w http.ResponseWriter, r *http.Request, dir, filename string) {
	m, err := readStagedMetadata(dir)
	if err != nil {
		s.internalError(w, err)
		return
	}
	for _, file := range m.Thanos.Files {
		if file.Path != filename {
			continue
		}
		if r.ContentLength >= 0 && r.ContentLength != file.Size {
			http.Error(w, "file size doesn't match meta.json", http.StatusBadRequest)
			return
		}
		if filename != "index" {
			if err := os.MkdirAll(filepath.Join(dir, "chunks"), 0700); err != nil {
				s.internalError(w, err)
				return
			}
			if err := syncDirectory(dir); err != nil {
				s.internalError(w, err)
				return
			}
		}
		if err := stageFile(dir, filename, r.Body, file.Size); err != nil {
			if errors.Is(err, errSizeMismatch) {
				http.Error(w, "file size doesn't match meta.json", http.StatusBadRequest)
			} else {
				s.internalError(w, err)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	http.Error(w, "unexpected file", http.StatusBadRequest)
}

func (s *Server) finish(w http.ResponseWriter, tenant, dir string, lock *sync.Mutex) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	if s.active != "" {
		http.Error(w, "too many block upload validations in progress, limit is 1", http.StatusTooManyRequests)
		return
	}
	if err := stageFile(dir, finishMarker, strings.NewReader(tenant), -1); err != nil {
		s.internalError(w, err)
		return
	}
	s.launch(tenant, dir, lock)
	w.WriteHeader(http.StatusOK)
}

// launch is called under s.mu. There is one accepted validation slot.
func (s *Server) launch(tenant, dir string, lock *sync.Mutex) {
	s.active = dir
	s.worker.Go(func() {
		err := s.validateAndPublish(tenant, dir)
		for delay := time.Second; errors.Is(err, prompart.ErrUploadPublication) && s.ctx.Err() == nil; delay = min(delay*2, 30*time.Second) {
			slog.Warn("retry Prometheus S3 publication", "block", filepath.Base(dir), "error", err, "delay", delay)
			timer := time.NewTimer(delay)
			select {
			case <-s.ctx.Done():
				timer.Stop()
			case <-timer.C:
				err = s.sink.Publish(s.ctx, tenant, dir)
			}
		}
		if err != nil {
			s.persistFailure(dir, err)
		}
		lock.Lock()
		defer lock.Unlock()
		if err == nil {
			s.removeStaging(dir)
		}
		s.mu.Lock()
		s.active = ""
		s.mu.Unlock()
	})
}

// Keep the validation slot occupied until the failure is durable. Otherwise a
// disk error followed by a second finish can leave two accepted uploads after
// a restart.
func (s *Server) persistFailure(dir string, failure error) {
	for delay := time.Second; s.ctx.Err() == nil; delay = min(delay*2, 30*time.Second) {
		err := stageFile(dir, "validation-error", strings.NewReader(failure.Error()), -1)
		if err == nil {
			return
		}
		slog.Error("record TSDB upload validation failure", "block", filepath.Base(dir), "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-s.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Server) removeStaging(dir string) {
	if err := os.RemoveAll(dir); err != nil {
		slog.Error("remove completed TSDB upload staging", "block", filepath.Base(dir), "error", err)
	}
}

func (s *Server) validateAndPublish(tenant, dir string) error {
	m, err := readStagedMetadata(dir)
	if err != nil {
		return err
	}
	if cutover := s.cutovers[tenant]; cutover != 0 && m.MinTime < cutover {
		return errors.New("block starts before the writable tenant cutover")
	}
	for _, file := range m.Thanos.Files {
		if file.Path == "meta.json" {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, file.Path))
		if err != nil {
			return fmt.Errorf("failed to stat %s: %w", file.Path, err)
		}
		if info.Size() != file.Size {
			return fmt.Errorf("file size mismatch for %s", file.Path)
		}
	}
	return s.sink.Publish(s.ctx, tenant, dir)
}

func (s *Server) internalError(w http.ResponseWriter, err error) {
	slog.Error("TSDB block upload", "error", err)
	http.Error(w, "internal server error", http.StatusInternalServerError)
}

func readStagedMetadata(dir string) (metadata, error) {
	var m metadata
	data, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return m, err
	}
	return m, json.Unmarshal(data, &m)
}

var errSizeMismatch = errors.New("file size doesn't match meta.json")

func stageFile(dir, filename string, src io.Reader, expected int64) error {
	dest := filepath.Join(dir, filename)
	tmp, err := os.CreateTemp(dir, ".upload-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if expected < 0 {
		_, err = io.Copy(tmp, src)
	} else {
		n, readErr := io.Copy(tmp, io.LimitReader(src, expected))
		err = readErr
		if err == nil && n != expected {
			err = errSizeMismatch
		} else if err == nil {
			// A streamed body can omit Content-Length. Never stage excess bytes.
			n, err = io.CopyN(io.Discard, src, 1)
			if n != 0 {
				err = errSizeMismatch
			} else if errors.Is(err, io.EOF) {
				err = nil
			}
		}
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), dest); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(dest))
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
