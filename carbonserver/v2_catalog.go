package carbonserver

// Merge one trie alternative at a time so that matches shared by separate
// brace alternatives keep their classic multiplicity and traversal order.
func unionFindMatches(native []findMatch, files []string, leaves []bool) []findMatch {
	if len(files) == 0 {
		return native
	}
	seen := make(map[findMatch]bool, len(native))
	for _, match := range native {
		seen[match] = true
	}
	for i, file := range files {
		match := findMatch{file, leaves[i]}
		if !seen[match] {
			seen[match] = true
			native = append(native, match)
		}
	}
	return native
}

func (listener *CarbonserverListener) classicTrieAlternative(pattern string, limit int) ([]string, []bool, error) {
	if index := listener.CurrentFileIndex(); index != nil && index.trieIdx != nil {
		files, leaves, nodes, _, err := index.trieIdx.query(pattern, limit, listener.expandGlobBraces)
		if err == nil {
			for _, node := range nodes {
				node.incrementReadHitsMetric()
			}
		}
		return files, leaves, err
	}
	// The classic filesystem fallback also serves during trie warmup.
	return listener.matchClassicTrigram(pattern, listener.logger)
}
