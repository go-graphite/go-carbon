package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

type partSnapshot struct {
	Version int        `json:"version"`
	Format  string     `json:"format"`
	Tenant  string     `json:"tenant,omitempty"`
	Parts   int        `json:"parts"`
	Names   []string   `json:"names"`
	Files   []partFile `json:"files"`
}

type partFile struct {
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

func (s partSnapshot) validate() error {
	if s.Version != 1 || s.Parts < 1 || s.Parts > len(s.Files) || len(s.Names) == 0 ||
		(s.Format != inventoryGCP3 && s.Format != inventoryPrometheus) ||
		(s.Tenant != "") != (s.Format == inventoryPrometheus) {
		return errors.New("invalid part snapshot header")
	}
	files := make(map[string]bool, len(s.Files))
	last := ""
	for _, f := range s.Files {
		sum, err := hex.DecodeString(f.SHA256)
		if !fs.ValidPath(f.Name) || f.Name == "." || strings.ContainsAny(f.Name, "\\:\x00") ||
			f.Name <= last || f.Bytes < 0 || f.Bytes > 1<<40 ||
			err != nil || len(sum) != sha256.Size || hex.EncodeToString(sum) != f.SHA256 {
			return fmt.Errorf("invalid snapshot file %q", f.Name)
		}
		files[f.Name] = true
		last = f.Name
	}
	for name := range files {
		for dir := path.Dir(name); dir != "."; dir = path.Dir(dir) {
			if files[dir] {
				return fmt.Errorf("snapshot path is both a file and directory: %q", dir)
			}
		}
	}
	last = ""
	for _, name := range s.Names {
		if name <= last || (s.Tenant != "" && !strings.HasPrefix(name, placementTenantPrefix(s.Tenant))) {
			return fmt.Errorf("invalid snapshot name %q", name)
		}
		last = name
	}
	return nil
}

type partSource struct {
	root     *os.Root
	manifest partSnapshot
	encoded  []byte
	digest   string
	files    []os.FileInfo
	rootInfo os.FileInfo
}

func openPartSource(ctx context.Context, dir, tenant string) (_ *partSource, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, root.Close())
		}
	}()
	s := &partSource{root: root, manifest: partSnapshot{Version: 1, Tenant: tenant}}
	s.rootInfo, err = os.Stat(dir)
	if err != nil {
		return nil, err
	}
	if tenant == "" {
		err = s.pinGraphite(ctx, dir)
	} else {
		err = s.pinPrometheus(ctx, dir, tenant)
	}
	if err != nil {
		return nil, err
	}
	slices.Sort(s.manifest.Names)
	s.manifest.Names = slices.Compact(s.manifest.Names)
	if err := s.manifest.validate(); err != nil {
		return nil, err
	}
	if err := s.check(ctx, false); err != nil {
		return nil, err
	}
	s.encoded, err = json.Marshal(s.manifest)
	if err != nil {
		return nil, err
	}
	if len(s.encoded) > partManifestLimit {
		return nil, errors.New("part snapshot manifest too large")
	}
	s.digest = partDigest(s.encoded)
	return s, nil
}

func (s *partSource) pinGraphite(ctx context.Context, dir string) error {
	s.manifest.Format = inventoryGCP3
	owner, err := v2core.OpenReadOnly(ctx, dir)
	if err != nil {
		return err
	}
	defer owner.Close()
	snapshot, err := owner.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	parts, err := snapshot.Parts()
	if err != nil {
		return err
	}
	l0, err := snapshot.L0()
	if err != nil {
		return err
	}
	if l0.Segments != 0 {
		return errors.New("native part source must have no pending L0 segments")
	}
	s.manifest.Parts = len(parts)
	catalogs := make(map[string]bool)
	for _, p := range parts {
		catalogs[path.Dir(path.Dir(p.Name))] = true
	}
	names := make(map[string]partFile)
	for _, p := range parts {
		names[p.Name] = partFile{p.Name, int64(p.Bytes), hex.EncodeToString(p.SHA256[:])}
		// The catalog binds the descriptor and serves as its authoritative copy.
	}
	// Copy the pinned owner catalogs and their immutable parts. Exclude stale
	// SSTs in parts/. Pebble requires its existing lock file on read-only opens.
	for cat := range catalogs {
		err := fs.WalkDir(s.root.FS(), cat, func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if name == path.Join(cat, "parts") {
				return fs.SkipDir
			}
			if !entry.IsDir() {
				names[name] = partFile{Name: name}
			}
			return ctx.Err()
		})
		if err != nil {
			return err
		}
	}
	if _, err := s.root.Lstat("restart.lock"); err == nil {
		names["restart.lock"] = partFile{Name: "restart.lock"}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := s.pinFiles(ctx, names); err != nil {
		return err
	}
	return snapshot.VisitPolicies(ctx, func(p v2core.ApplicationPolicy) error {
		s.manifest.Names = append(s.manifest.Names, p.Name)
		return nil
	})
}

func (s *partSource) pinPrometheus(ctx context.Context, dir, tenant string) error {
	s.manifest.Format = inventoryPrometheus
	names := map[string]partFile{"block.json": {Name: "block.json"}}
	// Pin the commit file before discovering the active part inventory.
	if err := s.pinFiles(ctx, names); err != nil {
		return err
	}
	parts, err := prompart.InspectImportedBlock(ctx, s.root)
	if err != nil {
		return err
	}
	s.manifest.Parts = len(parts)
	clear(names)
	for _, part := range parts {
		if part.Err != nil {
			return fmt.Errorf("source part %s: %w", part.Name, part.Err)
		}
		for _, f := range part.Files {
			name := path.Join(part.Name, f.Name)
			names[name] = partFile{name, int64(f.Bytes), hex.EncodeToString(f.SHA256[:])}
		}
	}
	if err := s.pinFiles(ctx, names); err != nil {
		return err
	}
	s.manifest.Names, err = promPlacementNames(ctx, dir, tenant)
	return err
}

func (s *partSource) pinFiles(ctx context.Context, expected map[string]partFile) error {
	names := make([]string, 0, len(expected))
	for name := range expected {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		info, err := s.root.Lstat(name)
		if err != nil {
			return fmt.Errorf("source %s: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("source %s: expected a regular file", name)
		}
		f := expected[name]
		n, sum, err := v2part.FingerprintFile(ctx, s.root, name)
		if err != nil {
			return fmt.Errorf("source %s: %w", name, err)
		}
		actual := hex.EncodeToString(sum[:])
		if f.SHA256 != "" && (f.Bytes != int64(n) || f.SHA256 != actual) {
			return fmt.Errorf("source %s: %w", name, v2part.ErrDigestMismatch)
		}
		s.files = append(s.files, info)
		s.manifest.Files = append(s.manifest.Files, partFile{name, int64(n), actual})
	}
	return nil
}

func (s *partSource) checkedFile(i int) (*os.File, error) {
	name := s.manifest.Files[i].Name
	info, err := s.root.Lstat(name)
	if err != nil || !samePartFile(s.files[i], info) {
		return nil, fmt.Errorf("pinned source file %q changed", name)
	}
	f, err := s.root.Open(name)
	if err != nil {
		return nil, err
	}
	info, err = f.Stat()
	if err != nil || !samePartFile(s.files[i], info) {
		f.Close()
		return nil, fmt.Errorf("pinned source file %q changed", name)
	}
	return f, nil
}

func samePartFile(a, b os.FileInfo) bool {
	return b != nil && os.SameFile(a, b) && a.Mode() == b.Mode() && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func (s *partSource) check(ctx context.Context, hash bool) error {
	info, err := os.Stat(s.root.Name())
	if err != nil || !os.SameFile(s.rootInfo, info) {
		return errors.New("pinned source root changed")
	}
	for i, entry := range s.manifest.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := s.checkedFile(i)
		if err != nil {
			return err
		}
		if hash {
			err = verifyPartBytes(ctx, f, entry)
		}
		info, statErr := f.Stat()
		if statErr != nil || !samePartFile(s.files[i], info) {
			err = fmt.Errorf("pinned source file %q changed", entry.Name)
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return nil
}

func (s *partSource) handler(token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !partAuthorized(r, token) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch r.URL.Path {
		case "/snapshot.json":
			if err := s.check(r.Context(), false); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(s.encoded)
		case "/verify":
			if r.Header.Get("If-Match") != s.digest {
				http.Error(w, "pinned source manifest changed", http.StatusPreconditionFailed)
				return
			}
			if err := s.check(r.Context(), true); err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			w.Header().Set("ETag", s.digest)
			w.WriteHeader(http.StatusNoContent)
		default:
			raw, ok := strings.CutPrefix(r.URL.Path, "/files/")
			i, err := strconv.Atoi(raw)
			if !ok || err != nil || i < 0 || i >= len(s.files) {
				http.NotFound(w, r)
				return
			}
			if r.Header.Get("If-Match") != s.digest {
				http.Error(w, "pinned source manifest changed", http.StatusPreconditionFailed)
				return
			}
			f, err := s.checkedFile(i)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			defer f.Close()
			w.Header().Set("Content-Length", strconv.FormatInt(s.manifest.Files[i].Bytes, 10))
			_, _ = io.CopyN(w, f, s.manifest.Files[i].Bytes)
		}
	}
}

func partDigest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func verifyPartBytes(ctx context.Context, r io.Reader, entry partFile) error {
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(partContextReader{ctx, r}, entry.Bytes+1))
	if err != nil {
		return err
	}
	if n != entry.Bytes || hex.EncodeToString(h.Sum(nil)) != entry.SHA256 {
		return fmt.Errorf("%s: part checksum or length mismatch", entry.Name)
	}
	return nil
}

type partContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r partContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func parsePartManifest(raw []byte) (partSnapshot, error) {
	var s partSnapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return s, err
	}
	canonical, err := json.Marshal(s)
	if err != nil || !bytes.Equal(raw, canonical) {
		return s, errors.New("part snapshot manifest is not canonical")
	}
	return s, s.validate()
}
