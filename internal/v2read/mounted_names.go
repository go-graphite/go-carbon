package v2read

import "slices"

// Cap recursion for adversarially deep chains of distinct prefixes.
const mountedSortMaxPartitions = 16

// sortMountedNames sorts the names from the physical-order mount merge for
// lexical discovery. An in-place MSD radix partition avoids comparing whole
// names repeatedly. Small buckets and very deep branches use slices.Sort.
func sortMountedNames(names []string, depth, partitions int) {
	const leafSize = 64
	if len(names) <= leafSize || partitions == 0 {
		slices.Sort(names)
		return
	}

	// Jump over a shared prefix in one pass, including prefixes that span
	// multiple Graphite path components.
	prefix := names[0]
	for _, name := range names[1:] {
		end := min(len(prefix), len(name))
		if prefix[depth:end] != name[depth:end] {
			end = depth
			for prefix[end] == name[end] {
				end++
			}
		}
		prefix = prefix[:end]
		if end == depth {
			break
		}
	}
	depth = len(prefix)

	const buckets = 257 // end-of-name, then the 256 byte values
	var next, end [buckets]int
	for _, name := range names {
		end[mountedNameBucket(name, depth)]++
	}
	if end[0] == len(names) {
		return
	}
	offset := 0
	for bucket, count := range &end {
		next[bucket] = offset
		offset += count
		end[bucket] = offset
	}

	// Move each misplaced name directly into the next free slot of its
	// bucket. Each move fills one slot, and end keeps the bucket boundaries.
	for bucket, limit := range &end {
		for next[bucket] < limit {
			i := next[bucket]
			dest := mountedNameBucket(names[i], depth)
			if dest != bucket {
				j := next[dest]
				names[i], names[j] = names[j], names[i]
			}
			next[dest]++
		}
	}
	for bucket := 1; bucket < buckets; bucket++ {
		if lo, hi := end[bucket-1], end[bucket]; hi-lo > 1 {
			sortMountedNames(names[lo:hi], depth+1, partitions-1)
		}
	}
}

func mountedNameBucket(name string, depth int) int {
	if len(name) == depth {
		return 0
	}
	return int(name[depth]) + 1
}
