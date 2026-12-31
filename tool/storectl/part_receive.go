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
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
)

type partPlacement struct {
	Version     int             `json:"version"`
	MapDigest   string          `json:"map_digest"`
	MapRevision uint64          `json:"map_revision"`
	Namespace   string          `json:"namespace"`
	Replica     string          `json:"replica"`
	Destination string          `json:"destination"`
	Keys        []placedPartKey `json:"keys"`
}

// The source's store-local IDs stay inside the immutable payload. Each
// logical name has a destination routing address in the selected replica.
type placedPartKey struct {
	Name   string `json:"name"`
	Group  string `json:"group"`
	VShard uint32 `json:"vshard"`
	Epoch  uint64 `json:"write_epoch"`
}

func mapPartKeys(doc v2placement.Document, replica, namespace, destination string, snapshot partSnapshot) (partPlacement, error) {
	out := partPlacement{Version: 1, Namespace: namespace, Replica: replica, Destination: destination}
	if !slices.ContainsFunc(doc.Stores, func(s v2placement.Store) bool { return s.ID == destination && !s.Blackhole }) {
		return out, fmt.Errorf("unknown live destination store %q", destination)
	}
	if snapshot.Tenant != "" && !slices.Contains(doc.Routing.Namespaces, v2placement.Namespace{
		ID: namespace, Prefix: placementTenantPrefix(snapshot.Tenant),
	}) {
		return out, fmt.Errorf("placement namespace %q does not match the snapshot tenant", namespace)
	}
	resolver, err := v2placement.NewResolver(doc, replica)
	if err != nil {
		return out, err
	}
	out.MapDigest, out.MapRevision = resolver.MapDigest(), resolver.MapRevision()
	out.Keys = make([]placedPartKey, 0, len(snapshot.Names))
	for _, name := range snapshot.Names {
		s, err := resolver.Select(name)
		if err != nil {
			return out, err
		}
		if s.Namespace != namespace {
			return out, fmt.Errorf("source name %q is outside placement namespace %q", name, namespace)
		}
		out.Keys = append(out.Keys, placedPartKey{name, s.Group, s.VShard, s.Replica.Epoch})
	}
	return out, nil
}

type partCopyResult struct {
	Parts        int     `json:"parts"`
	CopiedFiles  int     `json:"copied_files"`
	SkippedFiles int     `json:"skipped_files"`
	CopiedBytes  int64   `json:"copied_bytes"`
	SkippedBytes int64   `json:"skipped_bytes"`
	Snapshot     string  `json:"snapshot_sha256"`
	Seconds      float64 `json:"seconds"`
}

func partGet(ctx context.Context, client *http.Client, base, resource, token, digest string, status int) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+resource, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if digest != "" {
		req.Header.Set("If-Match", digest)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != status {
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("part source %s: HTTP %d: %s", resource, resp.StatusCode, bytes.TrimSpace(body))
	}
	return resp, nil
}

func receivePartSnapshot(ctx context.Context, client *http.Client, base, token, dir string, streams, bytesPerSecond int,
	place func(partSnapshot) (partPlacement, error)) (out partCopyResult, err error) {
	if streams < 1 || streams > 64 || bytesPerSecond < 1 {
		return out, errors.New("part copy needs 1..64 streams and a positive bytes-per-second cap")
	}
	start := time.Now()
	resp, err := partGet(ctx, client, base, "/snapshot.json", token, "", http.StatusOK)
	if err != nil {
		return out, err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, partManifestLimit+1))
	if err = errors.Join(err, resp.Body.Close()); err != nil {
		return out, err
	}
	if len(raw) > partManifestLimit {
		return out, errors.New("part snapshot manifest too large")
	}
	snapshot, err := parsePartManifest(raw)
	if err != nil {
		return out, err
	}
	placement, err := place(snapshot)
	if err != nil {
		return out, err
	}
	keys, err := json.Marshal(placement)
	if err != nil {
		return out, err
	}
	out.Parts, out.Snapshot = snapshot.Parts, partDigest(raw)
	if err := mkdirPartDir(dir); err != nil {
		return out, err
	}
	if err := syncPartDir(filepath.Dir(dir)); err != nil {
		return out, err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return out, err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return out, fmt.Errorf("offline part repository is already in use: %w", err)
	}

	stage, published, err := partStage(dir)
	if err != nil {
		return out, err
	}
	if err := pinPartReceipt(filepath.Join(stage, "snapshot.json"), raw, published); err != nil {
		return out, fmt.Errorf("source snapshot differs from the pinned copy: %w", err)
	}
	if err := pinPartReceipt(filepath.Join(stage, "placement.json"), keys, published); err != nil {
		return out, fmt.Errorf("destination or placement differs from the pinned copy: %w", err)
	}
	store := filepath.Join(stage, "store")
	partial := filepath.Join(stage, "partial")
	if !published {
		if err := mkdirPartDir(store); err != nil {
			return out, err
		}
		if err := mkdirPartDir(partial); err != nil {
			return out, err
		}
		if err := syncPartDir(stage); err != nil {
			return out, err
		}
		if err := makePartParents(store, snapshot.Files); err != nil {
			return out, err
		}
	}
	if st, err := os.Lstat(store); err != nil || !st.IsDir() {
		return out, fmt.Errorf("invalid verified store directory: %s", store)
	}
	storeRoot, err := os.OpenRoot(store)
	if err != nil {
		return out, err
	}
	defer storeRoot.Close()
	limiter := rate.NewLimiter(rate.Limit(bytesPerSecond), min(bytesPerSecond, partBufferSize))
	copied := make([]bool, len(snapshot.Files))
	group, copyCtx := errgroup.WithContext(ctx)
	group.SetLimit(streams)
	for i, entry := range snapshot.Files {
		if copyCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			have, err := existingPart(copyCtx, storeRoot, entry)
			if err != nil || have {
				return err
			}
			if published {
				return fmt.Errorf("published part file %q is missing", entry.Name)
			}
			if err := receivePartFile(copyCtx, client, base, token, out.Snapshot, store, partial, i, entry, limiter); err != nil {
				return fmt.Errorf("receive part file %q: %w", entry.Name, err)
			}
			copied[i] = true
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return out, err
	}
	// The errgroup context is canceled by Wait, including when all files pass.
	// Use the original context for the final source check and publication.
	resp, err = partGet(ctx, client, base, "/verify", token, out.Snapshot, http.StatusNoContent)
	if err != nil {
		return out, err
	}
	_ = resp.Body.Close()
	if resp.Header.Get("ETag") != out.Snapshot {
		return out, errors.New("source did not confirm the pinned snapshot digest")
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if !published {
		if err := os.RemoveAll(partial); err != nil {
			return out, err
		}
		if err := syncPartDir(stage); err != nil {
			return out, err
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if err := os.Rename(stage, filepath.Join(dir, "complete")); err != nil {
			return out, err
		}
	}
	if err := syncPartDir(dir); err != nil {
		return out, err
	}
	for i, f := range snapshot.Files {
		if copied[i] {
			out.CopiedFiles++
			out.CopiedBytes += f.Bytes
		} else {
			out.SkippedFiles++
			out.SkippedBytes += f.Bytes
		}
	}
	out.Seconds = time.Since(start).Seconds()
	return out, nil
}

// An existing target must be empty or contain exactly our own staging tree.
func partStage(dir string) (string, bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false, err
	}
	if len(entries) == 0 {
		stage := filepath.Join(dir, "pending")
		if err := os.Mkdir(stage, 0700); err != nil {
			return "", false, err
		}
		return stage, false, syncPartDir(dir)
	}
	entry := entries[0]
	if len(entries) != 1 || !entry.IsDir() || entry.Name() != "pending" && entry.Name() != "complete" {
		return "", false, errors.New("part target must be empty or a part copy repository")
	}
	return filepath.Join(dir, entry.Name()), entry.Name() == "complete", nil
}

func pinPartReceipt(path string, data []byte, published bool) error {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) && !published {
		return writePartReceipt(path, data)
	}
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() != int64(len(data)) {
		return errors.New("receipt type or size differs")
	}
	old, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(old, data) {
		return errors.New("receipt content differs")
	}
	return nil
}

func mkdirPartDir(path string) error {
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	return nil
}

func makePartParents(store string, files []partFile) error {
	made := map[string]bool{store: true}
	for _, entry := range files {
		err := makePartParent(filepath.Dir(filepath.Join(store, entry.Name)), made)
		if err != nil {
			return err
		}
	}
	return nil
}

func makePartParent(dir string, made map[string]bool) error {
	if made[dir] {
		return nil
	}
	parent := filepath.Dir(dir)
	if err := makePartParent(parent, made); err != nil {
		return err
	}
	if err := mkdirPartDir(dir); err != nil {
		return err
	}
	if err := syncPartDir(parent); err != nil {
		return err
	}
	made[dir] = true
	return nil
}

func existingPart(ctx context.Context, store *os.Root, entry partFile) (bool, error) {
	st, err := store.Lstat(entry.Name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !st.Mode().IsRegular() || st.Size() != entry.Bytes {
		return false, fmt.Errorf("verified file %q changed type or size", entry.Name)
	}
	f, err := store.Open(entry.Name)
	if err != nil {
		return false, err
	}
	err = errors.Join(verifyPartBytes(ctx, f, entry), f.Close())
	return err == nil, err
}

func receivePartFile(ctx context.Context, client *http.Client, base, token, digest, store, partial string, i int,
	entry partFile, limiter *rate.Limiter) error {
	stage := filepath.Join(partial, strconv.Itoa(i))
	// The per-file stage is disposable after a crash. The verified name
	// appears only after content validation and fsync.
	if err := os.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	resp, err := partGet(ctx, client, base, "/files/"+strconv.Itoa(i), token, digest, http.StatusOK)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.ContentLength >= 0 && resp.ContentLength != entry.Bytes {
		return errors.New("source file content length differs from the manifest")
	}
	f, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(stage)
	h := sha256.New()
	r := partRateReader{ctx, resp.Body, limiter}
	n, err := io.CopyBuffer(io.MultiWriter(f, h), io.LimitReader(r, entry.Bytes+1), make([]byte, partBufferSize))
	if err == nil && (n != entry.Bytes || hex.EncodeToString(h.Sum(nil)) != entry.SHA256) {
		err = errors.New("part checksum or length mismatch")
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	final := filepath.Join(store, entry.Name)
	if err := os.Rename(stage, final); err != nil {
		return err
	}
	// Sync both directories so a verified rename survives a restart and an
	// old partial name cannot reappear when the repository is published.
	return errors.Join(syncPartDir(filepath.Dir(final)), syncPartDir(partial))
}

type partRateReader struct {
	ctx context.Context
	r   io.Reader
	lim *rate.Limiter
}

func (r partRateReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p[:min(len(p), r.lim.Burst())])
	if waitErr := r.lim.WaitN(r.ctx, n); waitErr != nil {
		return 0, waitErr
	}
	return n, err
}
