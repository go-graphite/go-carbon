package carbonserver

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/blevesearch/mmap-go"
	"github.com/blevesearch/vellum"
)

const indexSnapshotVersion = 1

type snapshotFile struct {
	Name   string
	Size   int64
	SHA256 [sha256.Size]byte
}

type indexSnapshotManifest struct {
	Version         int
	Root            string
	Device, Inode   uint64
	Records         uint64
	Index, Metadata snapshotFile
	Source          snapshotSource
	// Optional, written by parallel scans: the directory catalogue (see
	// scan_dirs.go) and when the scan started, in Unix nanoseconds. Readers
	// that predate them ignore both.
	Dirs        *snapshotFile `json:",omitempty"`
	ScanStarted int64         `json:",omitempty"`
}

type snapshotSource struct {
	Device, Inode  uint64
	Size, Modified int64
}

func snapshotSourceIdentity(path string) (snapshotSource, error) {
	info, err := os.Stat(path)
	if err != nil {
		return snapshotSource{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return snapshotSource{}, fmt.Errorf("snapshot source identity is unavailable")
	}
	return snapshotSource{uint64(stat.Dev), uint64(stat.Ino), info.Size(), info.ModTime().UnixNano()}, nil
}

func snapshotManifestPath(fileListCache string) string {
	// Hidden names cannot be mistaken for legacy cache.<pid>.<time> dump files
	// when an installation puts its index and dumps in the same directory.
	return filepath.Join(filepath.Dir(fileListCache), "."+filepath.Base(fileListCache)+".snapshot.json")
}

func snapshotRootIdentity(root string) (string, uint64, uint64, error) {
	path, err := filepath.Abs(root)
	if err != nil {
		return "", 0, 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", 0, 0, err
	}
	if !info.IsDir() {
		return "", 0, 0, fmt.Errorf("snapshot data root is not a directory")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", 0, 0, fmt.Errorf("snapshot data root identity is unavailable")
	}
	return path, uint64(stat.Dev), uint64(stat.Ino), nil
}

// indexSnapshotWriter receives the same complete, ordered filesystem scan as
// FLCv2. It never replaces the legacy cache. A failed/incomplete scan aborts this
// optional accelerator, leaving the previous published generation intact.
type indexSnapshotWriter struct {
	fileListCache           string
	manifestPath            string
	manifest                indexSnapshotManifest
	indexFile, metaFile     *os.File
	indexHash, metaHash     hash.Hash
	indexBuffer, metaBuffer *bufio.Writer
	dirsFile                *os.File
	dirsHash                hash.Hash
	dirsBuffer              *bufio.Writer
	builder                 *vellum.Builder
	metadata                snapshotMetadataWriter
	key, previous           []byte
	closed                  bool
	failed                  error
	expectedSource          *snapshotSource
}

func newIndexSnapshotWriter(fileListCache, root string) (*indexSnapshotWriter, error) {
	w, err := newIndexSnapshotFiles(fileListCache, root)
	if err != nil {
		return nil, err
	}
	if w.builder, err = vellum.New(w.indexBuffer, nil); err != nil {
		_ = w.abort()
		return nil, err
	}
	return w, nil
}

// newIndexSnapshotFiles prepares the generation files without an FST builder,
// for writers that encode the index themselves.
func newIndexSnapshotFiles(fileListCache, root string) (_ *indexSnapshotWriter, err error) {
	w := &indexSnapshotWriter{fileListCache: fileListCache, manifestPath: snapshotManifestPath(fileListCache)}
	w.manifest.Version = indexSnapshotVersion
	w.manifest.Root, w.manifest.Device, w.manifest.Inode, err = snapshotRootIdentity(root)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = w.abort()
		}
	}()
	dir := filepath.Dir(w.manifestPath)
	w.indexFile, err = os.CreateTemp(dir, ".carbon-index-*.fst")
	if err != nil {
		return nil, err
	}
	w.metaFile, err = os.CreateTemp(dir, ".carbon-index-*.meta")
	if err != nil {
		return nil, err
	}
	w.indexHash, w.metaHash = sha256.New(), sha256.New()
	w.indexBuffer = bufio.NewWriterSize(io.MultiWriter(w.indexFile, w.indexHash), 1<<20)
	w.metaBuffer = bufio.NewWriterSize(io.MultiWriter(w.metaFile, w.metaHash), 1<<20)
	w.metadata.w = w.metaBuffer
	return w, nil
}

// addDirs prepares the optional directory catalogue file.
func (w *indexSnapshotWriter) addDirs() (err error) {
	if w.dirsFile, err = os.CreateTemp(filepath.Dir(w.manifestPath), ".carbon-index-*.dirs"); err != nil {
		return err
	}
	w.dirsHash = sha256.New()
	w.dirsBuffer = bufio.NewWriterSize(io.MultiWriter(w.dirsFile, w.dirsHash), 1<<20)
	return nil
}

// encodeSnapshotPath uses a separator smaller than every legal filename byte.
// This preserves filepath.Walk's directory-first lexical order without retaining
// and sorting the entire file list. FST builders require strictly ordered keys.
func encodeSnapshotPath[P string | []byte](dst []byte, path P) ([]byte, error) {
	dst = append(dst[:0], path...)
	if bytes.IndexByte(dst, 0) >= 0 {
		return nil, fmt.Errorf("snapshot path contains NUL")
	}
	for i, b := range dst {
		if b == '/' {
			dst[i] = 0
		}
	}
	return dst, nil
}

func (w *indexSnapshotWriter) append(entry *FLCEntry) error {
	return w.appendWithKey(entry, nil)
}

// appendWithKey reuses a key prepared by the sorted catalog merge. If key is
// nil, encode the filesystem path from entry.
func (w *indexSnapshotWriter) appendWithKey(entry *FLCEntry, key []byte) (err error) {
	if w.closed {
		return os.ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}
	defer func() {
		if err != nil {
			w.failed = err
		}
	}()
	if key == nil {
		w.key, err = encodeSnapshotPath(w.key, entry.Path)
		if err != nil {
			return err
		}
		key = w.key
	}
	if len(key) == 0 || key[0] != 0 || !bytes.HasSuffix(key, []byte(".wsp")) || bytes.HasSuffix(key, []byte("\x00.wsp")) {
		return fmt.Errorf("snapshot requires a complete metric path")
	}
	if w.manifest.Records != 0 && bytes.Compare(w.previous, key) >= 0 {
		return fmt.Errorf("snapshot scan paths are not strictly ordered")
	}
	if err := w.builder.Insert(key, w.manifest.Records); err != nil {
		return err
	}
	if err := w.metadata.append([4]int64{entry.LogicalSize, entry.PhysicalSize, entry.DataPoints, entry.FirstSeenAt}); err != nil {
		return err
	}
	w.previous = append(w.previous[:0], key...)
	w.manifest.Records++
	return nil
}

func snapshotWrittenFile(file *os.File, digest hash.Hash) (snapshotFile, error) {
	info, err := file.Stat()
	if err != nil {
		return snapshotFile{}, err
	}
	result := snapshotFile{Name: filepath.Base(file.Name()), Size: info.Size()}
	copy(result.SHA256[:], digest.Sum(nil))
	return result, nil
}

func (w *indexSnapshotWriter) finish() (err error) {
	if w.closed {
		return os.ErrClosed
	}
	defer func() {
		if err != nil {
			_ = w.abort()
		}
	}()
	if w.failed != nil {
		return w.failed
	}
	w.manifest.Source, err = snapshotSourceIdentity(w.fileListCache)
	if err != nil {
		return err
	}
	if w.expectedSource != nil && w.manifest.Source != *w.expectedSource {
		return fmt.Errorf("file list cache changed during snapshot bootstrap")
	}
	if w.builder != nil {
		if err = w.builder.Close(); err != nil {
			return err
		}
	}
	if err = w.metadata.finish(); err != nil {
		return err
	}
	if err = errors.Join(w.indexBuffer.Flush(), w.metaBuffer.Flush()); err != nil {
		return err
	}
	if err = errors.Join(w.indexFile.Sync(), w.metaFile.Sync()); err != nil {
		return err
	}
	w.manifest.Index, err = snapshotWrittenFile(w.indexFile, w.indexHash)
	if err != nil {
		return err
	}
	w.manifest.Metadata, err = snapshotWrittenFile(w.metaFile, w.metaHash)
	if err != nil {
		return err
	}
	if w.dirsFile != nil {
		if err = errors.Join(w.dirsBuffer.Flush(), w.dirsFile.Sync()); err != nil {
			return err
		}
		dirs, err := snapshotWrittenFile(w.dirsFile, w.dirsHash)
		if err != nil {
			return err
		}
		w.manifest.Dirs = &dirs
		if err = w.dirsFile.Close(); err != nil {
			return err
		}
	}
	if err = errors.Join(w.indexFile.Close(), w.metaFile.Close()); err != nil {
		return err
	}
	data, err := json.Marshal(w.manifest)
	if err != nil {
		return err
	}
	previous, _ := readIndexSnapshotManifest(w.manifestPath)
	published, err := publishSnapshotManifest(w.manifestPath, data)
	if published {
		// Published files must survive a directory-sync error.
		w.closed = true
	}
	if err != nil {
		return err
	}
	// Already-open mappings remain valid on Unix after unlink. New readers see
	// the new manifest; a racing open of the old generation falls back safely.
	if previous != nil {
		removeSnapshotFiles(filepath.Dir(w.manifestPath), previous)
	}
	removeOrphanDirs(filepath.Dir(w.manifestPath), &w.manifest)
	return nil
}

// removeOrphanDirs deletes directory catalogues no manifest refers to, such as
// one left behind when a release that predates them replaced its generation.
func removeOrphanDirs(dir string, current *indexSnapshotManifest) {
	names, err := filepath.Glob(filepath.Join(dir, ".carbon-index-*.dirs"))
	if err != nil {
		return
	}
	for _, name := range names {
		if current.Dirs == nil || filepath.Base(name) != current.Dirs.Name {
			_ = os.Remove(name)
		}
	}
}

func publishSnapshotManifest(path string, data []byte) (published bool, err error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".carbon-index-manifest-*")
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close(); _ = os.Remove(f.Name()) }()
	if _, err = f.Write(data); err != nil {
		return false, err
	}
	if err = f.Sync(); err != nil {
		return false, err
	}
	if err = f.Close(); err != nil {
		return false, err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return false, err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return true, err
	}
	return true, errors.Join(dir.Sync(), dir.Close())
}

func (w *indexSnapshotWriter) abort() error {
	if w.closed {
		return nil
	}
	w.closed = true
	var err error
	for _, file := range []*os.File{w.indexFile, w.metaFile, w.dirsFile} {
		if file != nil {
			err = errors.Join(err, file.Close(), os.Remove(file.Name()))
		}
	}
	return err
}

func validSnapshotFileName(name, extension string) bool {
	return filepath.Base(name) == name && strings.HasPrefix(name, ".carbon-index-") && strings.HasSuffix(name, extension)
}

func removeSnapshotFiles(dir string, manifest *indexSnapshotManifest) {
	files := []struct{ name, ext string }{{manifest.Index.Name, ".fst"}, {manifest.Metadata.Name, ".meta"}}
	if manifest.Dirs != nil {
		files = append(files, struct{ name, ext string }{manifest.Dirs.Name, ".dirs"})
	}
	for _, file := range files {
		if validSnapshotFileName(file.name, file.ext) {
			_ = os.Remove(filepath.Join(dir, file.name))
		}
	}
}

func readIndexSnapshotManifest(path string) (*indexSnapshotManifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 16*1024+1))
	if err != nil {
		return nil, err
	}
	if len(data) > 16*1024 {
		return nil, fmt.Errorf("snapshot manifest is oversized")
	}
	var manifest indexSnapshotManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, err
	}
	if manifest.Version != indexSnapshotVersion || !validSnapshotFileName(manifest.Index.Name, ".fst") || !validSnapshotFileName(manifest.Metadata.Name, ".meta") ||
		manifest.Dirs != nil && !validSnapshotFileName(manifest.Dirs.Name, ".dirs") {
		return nil, fmt.Errorf("unsupported index snapshot")
	}
	return &manifest, nil
}

type indexSnapshot struct {
	cleanup               runtime.Cleanup
	nodes                 snapshotQueryNodes
	openedAt              int64
	manifest              indexSnapshotManifest
	indexMap, metadataMap mmap.MMap
	index                 *vellum.FST
	metadata              *snapshotMetadata
	// keys reads index states directly; dirs is the optional directory
	// catalogue of the scan that wrote this generation.
	keys    *fstCursor
	dirsMap mmap.MMap
	dirs    *fstCursor
	// Admission remembers positive membership only for this generation.
	admissionMemo *snapshotAdmissionMemo
	// Namespace hashes computed for this generation, keyed by request prefix.
	hashes       sync.Map
	hashesCached atomic.Int32
}

func mapSnapshotFile(dir string, expected snapshotFile) (_ mmap.MMap, err error) {
	f, err := os.Open(filepath.Join(dir, expected.Name))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != expected.Size || info.Size() == 0 {
		return nil, fmt.Errorf("snapshot file size or type changed")
	}
	data, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(data) != expected.SHA256 {
		_ = data.Unmap()
		return nil, fmt.Errorf("snapshot checksum mismatch")
	}
	return data, nil
}

func openIndexSnapshot(fileListCache, root string) (_ *indexSnapshot, err error) {
	path := snapshotManifestPath(fileListCache)
	manifest, err := readIndexSnapshotManifest(path)
	if err != nil {
		return nil, err
	}
	root, device, inode, err := snapshotRootIdentity(root)
	if err != nil {
		return nil, err
	}
	if manifest.Root != root || manifest.Device != device || manifest.Inode != inode {
		return nil, fmt.Errorf("snapshot data root changed: saved path=%q device=%d inode=%d; current path=%q device=%d inode=%d", manifest.Root, manifest.Device, manifest.Inode, root, device, inode)
	}
	source, err := snapshotSourceIdentity(fileListCache)
	if err != nil {
		return nil, err
	}
	if source != manifest.Source {
		return nil, fmt.Errorf("snapshot source cache changed")
	}
	s := &indexSnapshot{manifest: *manifest, openedAt: time.Now().Unix()}
	defer func() {
		if err != nil {
			_ = s.close()
		}
	}()
	// Validate both immutable files concurrently, retaining both hashes and
	// waiting for every mapping before cleanup can run on an error.
	var checks [3]error
	var wg sync.WaitGroup
	wg.Go(func() { s.indexMap, checks[0] = mapSnapshotFile(filepath.Dir(path), manifest.Index) })
	wg.Go(func() { s.metadataMap, checks[1] = mapSnapshotFile(filepath.Dir(path), manifest.Metadata) })
	if manifest.Dirs != nil {
		wg.Go(func() { s.dirsMap, checks[2] = mapSnapshotFile(filepath.Dir(path), *manifest.Dirs) })
	}
	wg.Wait()
	if err = errors.Join(checks[:]...); err != nil {
		return nil, err
	}
	s.index, err = vellum.Load(s.indexMap)
	if err != nil {
		return nil, err
	}
	s.metadata, err = openSnapshotMetadata(s.metadataMap)
	if err != nil {
		return nil, err
	}
	if uint64(s.index.Len()) != manifest.Records || s.metadata.count != manifest.Records {
		return nil, fmt.Errorf("snapshot record counts differ")
	}
	if s.keys, err = newFSTCursor(s.indexMap); err != nil {
		return nil, err
	}
	if s.dirsMap != nil {
		// An unreadable catalogue only disables skipping unchanged directories.
		if _, loadErr := vellum.Load(s.dirsMap); loadErr == nil {
			s.dirs, _ = newFSTCursor(s.dirsMap)
		}
	}
	s.admissionMemo = newSnapshotAdmissionMemo(manifest.Records)
	s.cleanup = runtime.AddCleanup(s, func(m snapshotMappings) { _ = m.close() }, snapshotMappings{s.index, s.indexMap, s.metadataMap, s.dirsMap})
	return s, nil
}

// The mappings outlive the last query holding this snapshot, including queries
// using an index retired by a concurrent scan. Cached result nodes own their
// metadata and never point into the mappings.
type snapshotMappings struct {
	index                          *vellum.FST
	indexMap, metadataMap, dirsMap mmap.MMap
}

func (m snapshotMappings) close() error {
	var err error
	if m.index != nil {
		err = m.index.Close()
	}
	if m.indexMap != nil {
		err = errors.Join(err, m.indexMap.Unmap())
	}
	if m.metadataMap != nil {
		err = errors.Join(err, m.metadataMap.Unmap())
	}
	if m.dirsMap != nil {
		err = errors.Join(err, m.dirsMap.Unmap())
	}
	return err
}

// Explicit close is only for unpublished snapshots or tests with drained readers.
// Published generations use the reachability cleanup above.
func (s *indexSnapshot) close() error {
	s.cleanup.Stop()
	err := (snapshotMappings{s.index, s.indexMap, s.metadataMap, s.dirsMap}).close()
	s.index, s.indexMap, s.metadataMap, s.dirsMap = nil, nil, nil, nil
	return err
}

// containsMetric reports whether the generation holds the file of a dotted
// metric name. Unlike lookup it does not allocate: ingestion asks this for
// every metric entering the cache.
func (s *indexSnapshot) containsMetric(metric, fileExt string) (bool, error) {
	found, _, err := s.metricRow(metric, fileExt)
	return found, err
}

func (s *indexSnapshot) metricRow(metric, fileExt string) (bool, uint64, error) {
	defer runtime.KeepAlive(s)
	// Walk the existing immutable cursor directly: neither a key buffer nor
	// vellum's per-reader traversal scratch is needed, even for long names.
	cursor := s.keys
	state := cursor.accept(cursor.start(), 0)
	for i := 0; i < len(metric); i++ {
		c := metric[i]
		switch c {
		case 0:
			return false, 0, fmt.Errorf("snapshot path contains NUL")
		case '.', '/':
			c = 0
		}
		state = cursor.accept(state, c)
	}
	state = cursor.acceptString(state, fileExt)
	found, row := cursor.final(state)
	return found, row, nil
}

func (s *indexSnapshot) lookup(path string) (*FLCEntry, bool, error) {
	defer runtime.KeepAlive(s)
	key, err := encodeSnapshotPath(nil, path)
	if err != nil {
		return nil, false, err
	}
	row, ok, err := s.index.Get(key)
	if err != nil || !ok {
		return nil, ok, err
	}
	values, err := s.metadata.get(row)
	if err != nil {
		return nil, false, err
	}
	return &FLCEntry{Path: path, LogicalSize: values[0], PhysicalSize: values[1], DataPoints: values[2], FirstSeenAt: values[3]}, true, nil
}

// buildSnapshotFromCache bootstraps a compact generation from the same complete
// saved catalogue the legacy loader would publish. It does not wait for another
// filesystem walk or construct a heap node for every metric. A legacy unordered
// cache, unsupported format, cancellation, or write failure keeps the trie path.
func buildSnapshotFromCache(cache, root string, stop <-chan struct{}) (*indexSnapshot, error) {
	source, err := snapshotSourceIdentity(cache)
	if err != nil {
		return nil, err
	}
	reader, err := NewFileListCache(cache, FLCVersionUnspecified, 'r')
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if reader.GetVersion() != FLCVersion2 {
		return nil, fmt.Errorf("snapshot bootstrap requires file list cache v2")
	}
	writer, err := newIndexSnapshotWriter(cache, root)
	if err != nil {
		return nil, err
	}
	writer.expectedSource = &source
	defer writer.abort()
	for {
		select {
		case <-stop:
			return nil, fmt.Errorf("snapshot bootstrap stopped")
		default:
		}
		entry, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if err = writer.append(entry); err != nil {
			return nil, err
		}
	}
	if err = writer.finish(); err != nil {
		return nil, err
	}
	return openIndexSnapshot(cache, root)
}
