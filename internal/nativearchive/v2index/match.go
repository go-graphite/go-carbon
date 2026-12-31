package v2index

import (
	"context"
	"slices"
	"strings"
)

// VisitPaths yields possible matches at the requested depth, as Whisper paths
// without the leading slash or .wsp suffix. The caller supplies the matcher
// and the order used by its classic discovery mode.
func (s *Snapshot) VisitPaths(ctx context.Context, prefix string, depth int, visit func(path string, leaf bool)) error {
	i, _ := slices.BinarySearch(s.paths, prefix)
	for i < len(s.paths) {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := s.paths[i]
		if !strings.HasPrefix(path, prefix) {
			break
		}
		cut := depthBoundary(path, depth)
		i++
		if cut < 0 {
			if strings.Count(path, "/") == depth-1 {
				visit(path, true)
			}
			continue
		}
		branch := path[:cut]
		visit(branch, false)
		// '/' + 1 gives the first possible key after all descendants.
		skip, _ := slices.BinarySearch(s.paths[i:], branch+"0")
		i += skip
	}
	return ctx.Err()
}

func depthBoundary(path string, depth int) int {
	for i := 0; i < len(path); i++ {
		if path[i] == '/' {
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}
