package carbonserver

import (
	"context"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2index"
	"go.uber.org/zap"
)

func (listener *CarbonserverListener) getNativeFindGlobs(ctx context.Context, logger *zap.Logger, names []string) ([]globs, error) {
	native := listener.nativeArchive
	var expanded []globs
	err := native.reader.Find(ctx, func(index *v2index.Snapshot) error {
		// A fixed native dictionary can reuse its expansion while an empty
		// classic trie contributes no paths or read accounting.
		if listener.globCacheEnabled && listener.trieIndex && len(listener.globQueryRateLimiters) == 0 && listener.emptyClassicTrie() {
			native.findCacheInit.Do(func() { native.findCache = newExpireCache(listener.globCacheSizeMB) })
			var encoded []byte
			for _, name := range names {
				encoded = strconv.AppendQuote(encoded, name)
			}
			key := string(encoded)
			if cached, ok := native.findCache.ec.Get(key); ok {
				expanded = cached.([]globs)
				return nil
			}
			result, err := listener.collectNativeFind(ctx, logger, index, names, false)
			if err == nil && ctx.Err() == nil {
				native.findCache.ec.Set(key, result, uint64(len(key)+globsSize(result)), listener.discoveryCacheTTL(names))
			}
			expanded = result
			return err
		}
		var err error
		expanded, err = listener.collectNativeFind(ctx, logger, index, names, native.unionClassic)
		return err
	})
	return expanded, err
}

func (listener *CarbonserverListener) collectNativeFind(ctx context.Context, logger *zap.Logger, index *v2index.Snapshot, names []string, unionClassic bool) ([]globs, error) {
	t0 := time.Now()
	results := make(chan *ExpandedGlobResponse, len(names))
	var workers sync.WaitGroup
	// A canceled request can leave the collector before the workers exit.
	// Keep the reader pinned until they have all finished.
	defer workers.Wait()
	for _, name := range names {
		workers.Go(func() {
			results <- listener.expandNativeFind(ctx, index, name, unionClassic)
		})
	}
	expanded, err := listener.collectExpandedGlobs(ctx, logger, t0, names, results)
	return orderNativeFindGlobs(expanded, names), err
}

// Native Find returns query groups in request order.
func orderNativeFindGlobs(expanded []globs, names []string) []globs {
	if len(expanded) != len(names) {
		return expanded
	}
	for i := range expanded {
		if expanded[i].Name != names[i] {
			// Duplicate queries may straddle other queries in the request.
			// Place each result in the next slot for its query.
			slots := make(map[string][]int, len(names))
			for j, name := range names {
				slots[name] = append(slots[name], j)
			}
			ordered := make([]globs, len(expanded))
			for _, glob := range expanded {
				dest := slots[glob.Name]
				if len(dest) == 0 {
					return expanded
				}
				ordered[dest[0]] = glob
				slots[glob.Name] = dest[1:]
			}
			return ordered
		}
	}
	return expanded
}

func (listener *CarbonserverListener) expandNativeFind(ctx context.Context, index *v2index.Snapshot, query string, unionClassic bool) *ExpandedGlobResponse {
	result := &ExpandedGlobResponse{Name: query}
	if unionClassic {
		release, err := listener.acquireGlobQuerySlot(ctx, query)
		if err != nil {
			result.Err = err
			return result
		}
		if release != nil {
			defer release()
		}
	}
	if listener.trieIndex {
		result.Files, result.Leafs, result.Err = listener.matchNativeTrie(ctx, index, query, unionClassic)
	} else {
		result.Files, result.Leafs, result.Err = listener.matchNativeTrigram(ctx, index, query)
	}
	return result
}

// matchNativeTrie uses the same component matcher and brace expansion as the
// classic trie. Each expansion is a separate ordered traversal.
func (listener *CarbonserverListener) matchNativeTrie(ctx context.Context, index *v2index.Snapshot, query string, unionClassic bool) ([]string, []bool, error) {
	patterns, err := listener.triePatterns(query)
	if err != nil {
		return nil, nil, err
	}
	var files []string
	var leafs []bool
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			pattern = "*"
		}
		var matchers []nativeTrieComponent
		var components []string
		for component := range strings.SplitSeq(pattern, "/") {
			if component == "" {
				continue
			}
			m := nativeTrieComponent{literal: component}
			if strings.ContainsAny(component, "*?[{}") {
				m.glob, err = newGlobState(component, listener.expandGlobBraces)
				if err != nil {
					return nil, nil, err
				}
			}
			components = append(components, component)
			matchers = append(matchers, m)
		}
		if len(matchers) == 0 {
			continue
		}
		var matches []findMatch
		prefix := nativeFindPrefix(strings.Join(components, "/"), "*?[{")
		err := index.VisitPaths(ctx, prefix, len(matchers), func(path string, leaf bool) {
			if nativeTrieMatches(matchers, path) {
				matches = append(matches, findMatch{strings.ReplaceAll(path, "/", "."), leaf})
			}
		})
		if err != nil {
			return nil, nil, err
		}
		limit := max(1, listener.maxMetricsGlobbed-len(files))
		if unionClassic {
			classicFiles, classicLeafs, err := listener.classicTrieAlternative(pattern, limit)
			if err != nil {
				return nil, nil, err
			}
			matches = unionFindMatches(matches, classicFiles, classicLeafs)
		}
		slices.SortFunc(matches, compareNativeTrieMatches)
		for i, match := range matches {
			if i >= limit && match.path != matches[i-1].path {
				break
			}
			files = append(files, match.path)
			leafs = append(leafs, match.leaf)
		}
	}
	return files, leafs, nil
}

type findMatch struct {
	path string
	leaf bool
}

// Compare one segment at a time to match trie traversal at each level.
func compareNativeTrieMatches(a, b findMatch) int {
	left, right := a.path, b.path
	for {
		first, next, more := strings.Cut(left, ".")
		second, rest, _ := strings.Cut(right, ".")
		if order := strings.Compare(first, second); order != 0 {
			return order
		}
		if !more {
			break // All results for this expansion have the same depth.
		}
		left, right = next, rest
	}
	if a.leaf == b.leaf {
		return 0
	}
	if a.leaf {
		return -1
	}
	return 1
}

type nativeTrieComponent struct {
	literal string
	glob    *gmatcher
}

func nativeTrieMatches(matchers []nativeTrieComponent, path string) bool {
	i := 0
	for component := range strings.SplitSeq(path, "/") {
		matcher := matchers[i]
		i++
		if matcher.glob == nil {
			if component != matcher.literal {
				return false
			}
			continue
		}
		state := matcher.glob.dstates[0]
		for j := 0; j < len(component); j++ {
			state = state.step(component[j])
			if len(state.gstates) == 0 {
				return false
			}
		}
		if !state.matched() {
			return false
		}
	}
	return true
}

func (listener *CarbonserverListener) matchNativeTrigram(ctx context.Context, index *v2index.Snapshot, query string) ([]string, []bool, error) {
	patterns, err := listener.globPatterns(query, listener.logger)
	if err != nil {
		return nil, nil, err
	}
	paths := make(map[string]bool)
	for _, pattern := range patterns {
		prefix := strings.TrimSuffix(nativeFindPrefix(pattern, "*?[\\"), ".wsp")
		depth := strings.Count(pattern, "/") + 1
		err := index.VisitPaths(ctx, prefix, depth, func(path string, leaf bool) {
			if leaf {
				path += ".wsp"
			}
			if matched, err := filepath.Match(pattern, path); err == nil && matched {
				paths[path] = leaf
			}
		})
		if err != nil {
			return nil, nil, err
		}
	}
	if listener.nativeArchive.unionClassic {
		classic, leaves, err := listener.matchClassicTrigram(query, listener.logger)
		if err != nil {
			return nil, nil, err
		}
		for i, name := range classic {
			path := strings.ReplaceAll(name, ".", "/")
			if leaves[i] {
				path += ".wsp"
			}
			paths[path] = leaves[i]
		}
	}
	files := make([]string, 0, len(paths))
	for path := range paths {
		files = append(files, path)
	}
	slices.Sort(files)
	leafs := make([]bool, len(files))
	for i, path := range files {
		leafs[i] = paths[path]
		if leafs[i] {
			path = strings.TrimSuffix(path, ".wsp")
		}
		files[i] = strings.ReplaceAll(path, "/", ".")
	}
	return files, leafs, nil
}

func nativeFindPrefix(pattern, operators string) string {
	if i := strings.IndexAny(pattern, operators); i >= 0 {
		return pattern[:i]
	}
	return pattern
}
