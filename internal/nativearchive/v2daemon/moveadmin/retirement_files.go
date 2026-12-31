package moveadmin

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func validRetirementFiles(files []MoveFile) bool {
	last := ""
	for _, f := range files {
		if f.Name <= last || !fs.ValidPath(f.Name) || f.Name == "." ||
			strings.ContainsAny(f.Name, "\\:\x00") || f.Bytes < 0 || !moveDigest(f.SHA256) {
			return false
		}
		last = f.Name
	}
	return len(files) > 0
}

// inspectRetirementFiles refuses an unverified child. The initial inventory
// may add generated auxiliaries beside certified files, but later passes
// must match the pinned inventory, including auxiliaries, byte for byte.
func inspectRetirementFiles(ctx context.Context, archive *os.Root, expected []MoveFile, graph, prepare, partial bool) ([]MoveFile, error) {
	want := make(map[string]MoveFile, len(expected))
	dirs := make(map[string]bool)
	for _, f := range expected {
		want[f.Name] = f
		for dir := filepath.Dir(f.Name); dir != "."; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	var files []MoveFile
	err := fs.WalkDir(archive.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "." || entry.IsDir() && dirs[name] {
			return nil
		}
		certified, known := want[name]
		if !entry.Type().IsRegular() || !known && (!prepare || !retirementAuxiliary(archive, name, graph, want)) {
			return fmt.Errorf("unverified file in retirement inventory: %q", name)
		}
		n, sum, err := v2part.FingerprintFile(ctx, archive, name)
		if err != nil {
			return err
		}
		actual := MoveFile{name, int64(n), hex.EncodeToString(sum[:])}
		if known && certified != actual {
			return fmt.Errorf("retirement inventory changed at %q", name)
		}
		files = append(files, actual)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(files, func(a, b MoveFile) int { return strings.Compare(a.Name, b.Name) })
	if !partial {
		have := make(map[string]bool, len(files))
		for _, f := range files {
			have[f.Name] = true
		}
		for name := range want {
			if !have[name] {
				return nil, fmt.Errorf("missing retirement file %q", name)
			}
		}
	}
	return files, nil
}

func retirementAuxiliary(archive *os.Root, name string, graph bool, files map[string]MoveFile) bool {
	dir, base := filepath.Dir(name), filepath.Base(name)
	if graph {
		data, sidecar := strings.CutSuffix(name, ".descriptor")
		return sidecar && dir == "parts" && files[data].Name != ""
	}
	if name == ".import.json" {
		return true
	}
	descriptor, verifiedPart := files[filepath.Join(dir, "descriptor.json")]
	if !verifiedPart || filepath.Dir(dir) != "." || !strings.HasPrefix(dir, "part-") {
		return false
	}
	image, receipt := strings.CutSuffix(base, ".verified")
	if image != "index.sparse" && image != descriptor.SHA256+".mmap" {
		return false
	}
	if receipt {
		info, err := archive.Lstat(filepath.Join(dir, image))
		return err == nil && info.Mode().IsRegular()
	}
	return true
}

// Remove only the pinned file set. The caller has persisted the deletion
// decision and holds the archive's exclusive reader lease.
func unlinkRetirementFiles(ctx context.Context, archive, journal *os.Root, files, original []MoveFile, reach func(moveBoundary) error) error {
	for i, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := archive.Remove(file.Name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if i == 0 {
			if err := reach("first-unlink"); err != nil {
				return err
			}
		}
	}
	// Remove only known directories, deepest first. An unexpected entry
	// added after verification must prevent deletion, even on a retry.
	dirs := make(map[string]bool)
	for _, f := range original {
		for dir := filepath.Dir(f.Name); dir != "."; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
	}
	names := make([]string, 0, len(dirs))
	for dir := range dirs {
		names = append(names, dir)
	}
	slices.Sort(names)
	for _, dir := range slices.Backward(names) {
		if err := archive.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := journal.Remove("data"); err != nil {
		return err
	}
	if err := reach("unlinked"); err != nil {
		return err
	}
	return syncMoveDir(journal)
}
