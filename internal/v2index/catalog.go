// Package v2index provides an immutable Graphite name projection of a packed
// native catalog.
package v2index

import (
	"context"
	"iter"
	"os"
	"path"
	"slices"
	"strings"
)

// Snapshot contains sorted virtual paths. Names and directories share the
// projection: a branch exists if any leaf has that branch as a prefix.
type Snapshot struct {
	paths []string
}

// Open reuses the saved projection if it belongs to the pinned dictionary.
// The file is a disposable cache. A read-only filesystem can build the same
// projection in memory, and a damaged cache can be replaced atomically.
func Open(ctx context.Context, root *os.Root, digest string, count, maxNameBytes int, names iter.Seq[string]) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if paths, err := readBase(ctx, root, digest, count, maxNameBytes); err == nil {
		return &Snapshot{paths: paths}, nil
	}
	paths := make([]string, 0, count)
	for name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Normalize the virtual path as the classic scan does. Using the
		// suffix here preserves a literal final component named ".wsp".
		clean := path.Clean("/" + strings.ReplaceAll(name, ".", "/") + ".wsp")
		paths = append(paths, strings.TrimSuffix(clean[1:], ".wsp"))
	}
	slices.Sort(paths)
	paths = slices.Compact(paths)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The catalog is authoritative even when a cache write is unavailable.
	_ = writeBase(ctx, root, digest, paths)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Snapshot{paths: paths}, nil
}
