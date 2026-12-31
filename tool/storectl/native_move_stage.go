package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"golang.org/x/sync/errgroup"
)

func nativeMoveStage(ctx context.Context, args []string, out io.Writer) (err error) {
	f := flag.NewFlagSet("move stage", flag.ContinueOnError)
	var p placementFlags
	p.bind(f)
	root := f.String("root", "", "existing offline writable native owner")
	copyPath := f.String("copy", "", "offline part copy repository containing complete/")
	id := f.String("id", "", "stable move operation ID")
	destination := f.String("destination", "", "bound destination store incarnation")
	snapshotDigest := f.String("expect-snapshot", "", "SHA-256 of the completed snapshot manifest")
	epoch := f.Uint64("expect-epoch", 0, "require this write epoch on every copied key (optional)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" || *copyPath == "" || *id == "" || *destination == "" || *snapshotDigest == "" {
		return errors.New("move stage requires --root, --copy, --id, --destination, --expect-snapshot and placement flags")
	}
	doc, err := p.open()
	if err != nil {
		return err
	}
	copyRoot, err := openMoveCopy(*copyPath)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, copyRoot.Close()) }()
	receipt, err := readStagingCopy(copyRoot, doc, p, *destination, *snapshotDigest, *epoch)
	if err != nil {
		return err
	}
	a, err := moveadmin.OpenMoveAdmin(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, a.Close()) }()
	if pathContains(copyRoot.Name(), a.Path()) || pathContains(a.Path(), copyRoot.Name()) {
		return errors.New("copy repository and destination owner must be disjoint")
	}
	request := moveadmin.MoveRequest{
		ID: *id, Destination: *destination, MapSHA256: p.digest,
		SnapshotSHA256: *snapshotDigest, PlacementSHA256: partDigest(receipt.placementRaw),
	}
	intent, installed, err := a.Stage(ctx, request, func(dir string, published bool) (moveadmin.MovePayload, error) {
		return receipt.prepare(ctx, copyRoot, dir, published)
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Installed bool                 `json:"installed"`
		Intent    moveadmin.MoveIntent `json:"intent"`
	}{installed, intent})
}

func pathContains(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

// Keep the completed repository under a shared lock while staging. The copy command takes
// the exclusive lock when writing or publishing a repository.
type moveCopy struct {
	*os.Root
	lock *os.File
}

func (c moveCopy) Close() error { return errors.Join(c.lock.Close(), c.Root.Close()) }

func openMoveCopy(dir string) (_ moveCopy, err error) {
	dir, err = filepath.Abs(dir)
	if err != nil {
		return moveCopy{}, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return moveCopy{}, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return moveCopy{}, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, root.Close())
		}
	}()
	lock, err := root.Open(".")
	if err != nil {
		return moveCopy{}, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return moveCopy{}, errors.Join(fmt.Errorf("lock completed copy: %w", err), lock.Close())
	}
	return moveCopy{root, lock}, nil
}

type stagingCopy struct {
	snapshotRaw, placementRaw []byte
	snapshot                  partSnapshot
	keys                      []movecatalog.MoveKey
}

func readStagingCopy(copyRoot moveCopy, doc v2placement.Document, p placementFlags, dest, digest string, epoch uint64) (stagingCopy, error) {
	var r stagingCopy
	entries, err := fs.ReadDir(copyRoot.FS(), ".")
	if err != nil {
		return r, err
	}
	if len(entries) != 1 || entries[0].Name() != "complete" || !entries[0].IsDir() {
		return r, errors.New("stage requires a completed offline part copy")
	}
	r.snapshotRaw, err = readCopyReceipt(copyRoot.Root, "complete/snapshot.json")
	if err != nil {
		return r, err
	}
	if partDigest(r.snapshotRaw) != digest {
		return r, errors.New("completed copy snapshot digest differs from --expect-snapshot")
	}
	r.snapshot, err = parsePartManifest(r.snapshotRaw)
	if err != nil {
		return r, err
	}
	r.placementRaw, err = readCopyReceipt(copyRoot.Root, "complete/placement.json")
	if err != nil {
		return r, err
	}
	want, err := mapPartKeys(doc, p.replica, p.namespace, dest, r.snapshot)
	if err != nil {
		return r, err
	}
	canonical, err := json.Marshal(want)
	if err != nil {
		return r, err
	}
	if !bytes.Equal(canonical, r.placementRaw) {
		return r, fmt.Errorf("copy placement receipt differs from the current map: %w", v2placement.ErrStaleEpoch)
	}
	r.keys = make([]movecatalog.MoveKey, 0, len(want.Keys))
	for _, k := range want.Keys {
		if epoch != 0 && k.Epoch != epoch {
			return r, fmt.Errorf("%s has epoch %d, expected %d: %w", k.Name, k.Epoch, epoch, v2placement.ErrStaleEpoch)
		}
		r.keys = append(r.keys, movecatalog.MoveKey(k))
	}
	return r, nil
}

func readCopyReceipt(root *os.Root, name string) (raw []byte, err error) {
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > partManifestLimit {
		return nil, fmt.Errorf("invalid copy receipt %q", name)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	raw, err = io.ReadAll(io.LimitReader(f, partManifestLimit+1))
	if len(raw) > partManifestLimit {
		return nil, fmt.Errorf("copy receipt %q exceeds size limit", name)
	}
	return raw, err
}

func (r stagingCopy) prepare(ctx context.Context, repo moveCopy, dir string, published bool) (_ moveadmin.MovePayload, err error) {
	var payload moveadmin.MovePayload
	if err := pinPartReceipt(filepath.Join(dir, "snapshot.json"), r.snapshotRaw, published); err != nil {
		return payload, err
	}
	if err := pinPartReceipt(filepath.Join(dir, "placement.json"), r.placementRaw, published); err != nil {
		return payload, err
	}
	input, err := openStagingStore(repo.Root, "complete/store")
	if err != nil {
		return payload, err
	}
	defer func() { err = errors.Join(err, input.Close()) }()
	if err := verifyMoveFileSet(input, r.snapshot.Files); err != nil {
		return payload, err
	}
	store := filepath.Join(dir, "store")
	partials := filepath.Join(dir, "partial")
	if !published {
		for _, path := range []string{store, partials} {
			if err := mkdirPartDir(path); err != nil {
				return payload, err
			}
		}
		if err := syncPartDir(dir); err != nil {
			return payload, err
		}
		if err := makePartParents(store, r.snapshot.Files); err != nil {
			return payload, err
		}
	}
	parent, err := os.OpenRoot(dir)
	if err != nil {
		return payload, err
	}
	defer func() { err = errors.Join(err, parent.Close()) }()
	target, err := openStagingStore(parent, "store")
	if err != nil {
		return payload, err
	}
	defer func() { err = errors.Join(err, target.Close()) }()
	if err := stageMoveFiles(ctx, input, target, partials, r.snapshot.Files, published); err != nil {
		return payload, err
	}
	if err := verifyMoveFileSet(target, r.snapshot.Files); err != nil {
		return payload, err
	}
	if !published {
		if err := os.Remove(partials); err != nil {
			return payload, err
		}
		if err := syncPartDir(dir); err != nil {
			return payload, err
		}
	}
	names, parts, err := moveStoreNames(ctx, target, r.snapshot)
	if err != nil {
		return payload, err
	}
	if parts != r.snapshot.Parts {
		return payload, errors.New("copied native catalog part count differs from the snapshot")
	}
	return moveadmin.MovePayload{Format: r.snapshot.Format, Parts: parts, Files: len(r.snapshot.Files), Keys: r.keys, Source: names}, nil
}

func openStagingStore(root *os.Root, name string) (*os.Root, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("verified store %q is not a directory", name)
	}
	return root.OpenRoot(name)
}

// Check the exact file set, rejecting even in-root symlinks. The subsequent
// reads check regular-file type, byte count and hash under the scoped roots.
func verifyMoveFileSet(root *os.Root, files []partFile) error {
	expected := make(map[string]bool, len(files))
	for _, f := range files {
		expected[f.Name] = true
	}
	err := fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() || !expected[name] {
			return fmt.Errorf("unexpected move file %q", name)
		}
		delete(expected, name)
		return nil
	})
	if err == nil && len(expected) != 0 {
		err = errors.New("move repository is missing files")
	}
	return err
}

func stageMoveFiles(ctx context.Context, input, target *os.Root, partials string, files []partFile, published bool) error {
	group, copyCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for i, entry := range files {
		if copyCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			return stageMoveFile(copyCtx, input, target, partials, i, entry, published)
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func stageMoveFile(ctx context.Context, input, target *os.Root, partials string, i int, entry partFile, published bool) (err error) {
	// Remove only a stale temporary file belonging to this manifest entry.
	temp := filepath.Join(partials, strconv.Itoa(i))
	if !published {
		if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	have, err := existingPart(ctx, target, entry)
	if err != nil {
		return err
	}
	if have || published {
		if !have {
			return fmt.Errorf("staged file %q is missing", entry.Name)
		}
		ok, err := existingPart(ctx, input, entry)
		if !ok && err == nil {
			err = fmt.Errorf("copy file %q is missing", entry.Name)
		}
		return err
	}
	src, err := input.Open(entry.Name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, src.Close()) }()
	st, err := src.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() != entry.Bytes {
		return fmt.Errorf("copy file %q has changed type or size", entry.Name)
	}
	dst, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	err = verifyPartBytes(ctx, io.TeeReader(src, dst), entry)
	if err == nil {
		err = dst.Sync()
	}
	if err := errors.Join(err, dst.Close()); err != nil {
		return err
	}
	final := filepath.Join(target.Name(), filepath.FromSlash(entry.Name))
	if err := os.Rename(temp, final); err != nil {
		return err
	}
	return errors.Join(syncPartDir(filepath.Dir(final)), syncPartDir(partials))
}

func moveStoreNames(ctx context.Context, root *os.Root, snapshot partSnapshot) (map[string]movecatalog.MoveSource, int, error) {
	if snapshot.Format == inventoryGCP3 {
		return movecatalog.ReadMoveDictionary(ctx, root.Name())
	}
	parts, err := prompart.InspectImportedBlock(ctx, root)
	if err != nil {
		return nil, 0, err
	}
	files := []partFile{{Name: "block.json"}}
	for _, part := range parts {
		if part.Err != nil {
			return nil, 0, fmt.Errorf("copied Prometheus part %q: %w", part.Name, part.Err)
		}
		for _, file := range part.Files {
			files = append(files, partFile{Name: path.Join(part.Name, file.Name)})
		}
	}
	if err := verifyMoveFileSet(root, files); err != nil {
		return nil, 0, err
	}
	keys, err := promPlacementNames(ctx, root.Name(), snapshot.Tenant)
	if err != nil {
		return nil, 0, err
	}
	names := make(map[string]movecatalog.MoveSource, len(keys))
	for _, key := range keys {
		names[key] = movecatalog.MoveSource{}
	}
	return names, len(parts), nil
}
