package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/v2convert"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

const maxReceiptBytes = 64 << 20

// Bootstrap creates an offline owner from a committed v2convert export.
// Supply its completed dictionary directory when the receipt carries IDs.
func Bootstrap(ctx context.Context, dest, export, dictionary string) error {
	return bootstrap(ctx, dest, export, dictionary, nil)
}

func bootstrap(ctx context.Context, dest, export, dictionary string, observe func(publishStep)) (err error) {
	dest, err = ownerDestination(dest)
	if err != nil {
		return err
	}
	export, err = offlineInput(export, dest)
	if err != nil {
		return err
	}
	if dictionary != "" {
		dictionary, err = offlineInput(dictionary, dest)
		if err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(export)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	receipt, err := readReceipt(root)
	if err != nil {
		return err
	}
	names, err := dictionaryNames(ctx, receipt, dictionary)
	if err != nil {
		return err
	}
	parts := make([]part, 0, len(receipt.Files)/2)
	defer func() {
		for _, p := range parts {
			err = errors.Join(err, p.pin.Close())
		}
	}()
	files := make(map[string]v2convert.File, len(receipt.Files))
	for _, f := range receipt.Files {
		if !filepath.IsLocal(f.Name) || filepath.Base(f.Name) != f.Name ||
			!strings.HasSuffix(f.Name, ".sst") && !strings.HasSuffix(f.Name, ".sst.descriptor") {
			return fmt.Errorf("invalid converter file name %q", f.Name)
		}
		if _, exists := files[f.Name]; exists {
			return fmt.Errorf("duplicate converter file %q", f.Name)
		}
		files[f.Name] = f
	}
	scopes := make(map[v2part.Scope]bool, len(parts))
	wanted := make(map[string]bool, len(receipt.Names))
	for _, name := range receipt.Names {
		if name == "" || len(name) > v2part.MaxNameBytes {
			return errors.New("invalid metric name in converter receipt")
		}
		if _, exists := wanted[name]; exists {
			return errors.New("duplicate metric name in converter receipt")
		}
		wanted[name] = false
	}
	var records uint64
	for _, f := range receipt.Files {
		if !strings.HasSuffix(f.Name, ".sst") {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		sidecar := f.Name + ".descriptor"
		raw, err := readFile(root, sidecar, v2part.MaxDescriptorBytes)
		if err != nil {
			return err
		}
		d, err := v2part.ParseDescriptor(raw)
		if err != nil {
			return fmt.Errorf("parse %s: %w", sidecar, err)
		}
		if !matchesFile(files[sidecar], uint64(len(raw)), sha256.Sum256(raw)) || !matchesFile(f, d.Bytes, d.SHA256) ||
			d.Scope.Group != receipt.Group || d.Scope.Part != receipt.Part || d.Source != receipt.Source ||
			(d.Encoding == v2part.DenseEncoding) != (receipt.PartLayout == v2convert.DenseLayout) || scopes[d.Scope] {
			return fmt.Errorf("converter receipt differs from %s", f.Name)
		}
		pin, err := v2part.Pin(ctx, root, f.Name, d)
		if err != nil {
			return err
		}
		parts = append(parts, part{raw: raw, pin: pin})
		scopes[d.Scope] = true
		if err := pin.Scan(ctx, func(row v2part.Row) error {
			key, err := v2part.Decode(row.Key)
			if err != nil {
				return err
			}
			name := string(key.Metric)
			if _, allowed := wanted[name]; !allowed {
				return errors.New("part has a metric outside the converter receipt")
			}
			wanted[name] = true
			if records == receipt.Records {
				return errors.New("part row count exceeds converter receipt")
			}
			records++
			return nil
		}); err != nil {
			return fmt.Errorf("scan %s: %w", f.Name, err)
		}
	}
	if len(parts)*2 != len(files) || records != receipt.Records {
		return errors.New("converter receipt has unpaired files or a different row count")
	}
	for name, found := range wanted {
		if !found {
			return fmt.Errorf("converter files lack metric %q", name)
		}
	}
	return publish(ctx, dest, parts, names, observe)
}

func offlineInput(path, dest string) (string, error) {
	if path == "" {
		return "", errors.New("offline source required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	if containsPath(path, dest) || containsPath(dest, path) {
		return "", errors.New("owner and source must be disjoint")
	}
	return path, nil
}

func readFile(root *os.Root, name string, maxBytes int64) ([]byte, error) {
	f, err := openRegular(root, name)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s exceeds its size limit", name)
	}
	return data, nil
}

func readReceipt(root *os.Root) (v2convert.Receipt, error) {
	var r v2convert.Receipt
	raw, err := readFile(root, "receipt.json", maxReceiptBytes)
	if err != nil {
		return r, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return r, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return r, errors.New("trailing data in converter receipt")
	}
	if r.Version != 1 || r.Records == 0 || len(r.Names) == 0 || len(r.Files) < 2 || len(r.Files) > 2*maxParts ||
		r.PartLayout != "" && r.PartLayout != v2convert.DenseLayout {
		return r, errors.New("invalid converter receipt")
	}
	return r, nil
}

func matchesFile(f v2convert.File, bytes uint64, digest v2part.Digest) bool {
	return f.Bytes == bytes && f.SHA256 == hex.EncodeToString(digest[:])
}

func dictionaryNames(ctx context.Context, r v2convert.Receipt, path string) (_ []nameBinding, err error) {
	if len(r.Dictionary) == 0 && path == "" {
		return nil, nil
	}
	if path == "" || len(r.Dictionary) != len(r.Names) {
		return nil, errors.New("the converter receipt and its dictionary must cover the same names")
	}
	d, err := v2dict.OpenReadOnly(path)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	names := make([]nameBinding, 0, len(r.Dictionary))
	wanted := make(map[string]bool, len(r.Names))
	for _, name := range r.Names {
		wanted[name] = true
	}
	for _, entry := range r.Dictionary {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name, found, err := d.LookupID(string(r.Group), entry.VShard, entry.ID)
		if err != nil {
			return nil, err
		}
		if !found || name != entry.Name || !wanted[name] || partsformat.Route(v2part.ID(name)) != entry.VShard {
			return nil, fmt.Errorf("converter dictionary differs for %q", entry.Name)
		}
		delete(wanted, name)
		names = append(names, nameBinding{nameID: nameID{r.Group, entry.VShard, entry.ID}, Name: name})
	}
	return names, nil
}

type publishStep uint8

const (
	catalogWritten publishStep = iota + 1
	catalogSynced
	catalogRenamed
	ownerSynced
)

func publish(ctx context.Context, dest string, parts []part, names []nameBinding, observe func(publishStep)) (err error) {
	if len(parts) == 0 {
		return ErrNoCatalog
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(dest, 0750); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := checkDestination(dest); err != nil {
		return err
	}
	lock, err := v2root.Acquire(dest)
	if err != nil {
		return fmt.Errorf("lock native owner: %w", err)
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if err := checkDestination(dest); err != nil {
		return err
	}
	if err := syncDirectory(filepath.Dir(dest)); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(dest, stagePrefix)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	partDir := filepath.Join(stage, "parts")
	if err := os.Mkdir(partDir, 0700); err != nil {
		return err
	}
	for _, p := range parts {
		if err := copyPart(ctx, partDir, p); err != nil {
			return err
		}
	}
	if err := syncDirectory(partDir); err != nil {
		return err
	}
	if err := writeCatalog(stage, parts, names, observe); err != nil {
		return err
	}
	if err := syncDirectory(stage); err != nil {
		return err
	}
	reached(observe, catalogSynced)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(stage, filepath.Join(dest, firstOwner)); err != nil {
		return err
	}
	reached(observe, catalogRenamed)
	if err := syncDirectory(dest); err != nil {
		return err
	}
	reached(observe, ownerSynced)
	return nil
}

func checkDestination(dest string) error {
	st, err := os.Lstat(dest)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return errors.New("native root must be a directory")
	}
	entries, err := os.ReadDir(dest)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		switch {
		case entry.Name() == "restart.lock" && entry.Type().IsRegular():
		case strings.HasPrefix(entry.Name(), stagePrefix) && entry.IsDir():
			// A crash can leave an unpublished stage. It never participates
			// in open, and a retry stages a new catalog under the same lock.
		default:
			return fmt.Errorf("native root already contains %q", entry.Name())
		}
	}
	return nil
}

func copyPart(ctx context.Context, dir string, p part) error {
	h := p.pin.Header()
	dst := filepath.Join(dir, hex.EncodeToString(h.SHA256[:])+".sst")
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	hash := sha256.New()
	err = p.pin.CopyTo(ctx, io.MultiWriter(f, hash))
	if err == nil && !bytes.Equal(hash.Sum(nil), h.SHA256[:]) {
		err = v2part.ErrDigestMismatch
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func writeCatalog(dir string, parts []part, names []nameBinding, observe func(publishStep)) (err error) {
	db, err := pebble.Open(dir, &pebble.Options{MemTableSize: 1 << 20, ErrorIfExists: true})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	batch := db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	meta, err := json.Marshal(catalog{Version: catalogVersion, Names: names})
	if err != nil {
		return err
	}
	if err := batch.Set(catalogKey, meta, nil); err != nil {
		return err
	}
	for _, p := range parts {
		h := p.pin.Header()
		if err := batch.Set(append(bytes.Clone(partPrefix), h.SHA256[:]...), p.raw, nil); err != nil {
			return err
		}
	}
	// The catalog is still inside an unpublished stage. Flush makes the
	// table and its manifest durable before renaming the owner directory.
	if err := batch.Commit(pebble.NoSync); err != nil {
		return err
	}
	reached(observe, catalogWritten)
	return db.Flush()
}

func reached(observe func(publishStep), step publishStep) {
	if observe != nil {
		observe(step)
	}
}
