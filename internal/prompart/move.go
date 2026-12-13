package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// WriteMoveInventory publishes no state. It builds the next local Prometheus
// inventory in a private directory by linking immutable imported blocks. A
// repeated ULID is admissible only when its committed manifest is identical.
func WriteMoveInventory(ctx context.Context, active, copied, dest string) error {
	blocks := make(map[string][]byte)
	imported := ImportedRoot(dest)
	if err := os.MkdirAll(imported, 0700); err != nil {
		return err
	}
	add := func(root *os.Root, inv importedInventory) error {
		raw, err := readInventoryFile(root, manifestName, maxInventoryBytes)
		if err != nil {
			return err
		}
		if previous, found := blocks[inv.Block]; found {
			if !bytes.Equal(previous, raw) {
				return fmt.Errorf("Prometheus block %s has a conflicting manifest", inv.Block)
			}
			return nil
		}
		blocks[inv.Block] = raw
		return linkMoveBlock(ctx, root, filepath.Join(imported, inv.Block))
	}
	if active != "" {
		if err := visitSealedInventories(ctx, active, add); err != nil {
			return err
		}
	}
	if err := visitSealedInventories(ctx, copied, add); err != nil {
		return err
	}
	for _, path := range []string{imported, filepath.Dir(imported), dest} {
		if err := syncMovePath(path); err != nil {
			return err
		}
	}
	return nil
}

func linkMoveBlock(ctx context.Context, source *os.Root, dest string) error {
	var dirs []string
	err := fs.WalkDir(source.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(dest, filepath.FromSlash(name))
		if entry.IsDir() {
			dirs = append(dirs, path)
			return os.Mkdir(path, 0700)
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("unexpected imported block file %q", name)
		}
		return os.Link(filepath.Join(source.Name(), filepath.FromSlash(name)), path)
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncMovePath(dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

func syncMovePath(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
