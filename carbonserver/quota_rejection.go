package carbonserver

import (
	"slices"
	"strings"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/points"
)

const (
	rejectedMetricSlots   = 1 << 15
	rejectedMetricMaxName = 512
	rejectedMetricMaxDirs = 16
)

// Only snapshot facts are memoized: the exact name is absent from the FST,
// and these directories precede any overlay-dependent part of its path. A
// new trie starts with an empty memo. Entries are immutable after publication.
// Direct replacement and the name/depth limits bound retained memory.
type rejectedMetricPaths [rejectedMetricSlots]rejectedMetricSlot

type rejectedMetricSlot struct {
	path atomic.Pointer[rejectedMetricPath]
	seen atomic.Uint64
}

type rejectedMetricPath struct {
	name string
	dirs []*trieNode
	next int
}

func (paths *rejectedMetricPaths) lookup(name string, hash uint64) *rejectedMetricPath {
	if paths != nil {
		path := paths[hash&(rejectedMetricSlots-1)].path.Load()
		if path != nil && path.name == name {
			return path
		}
	}
	return nil
}

func (ti *trieIndex) throttleMetricHashed(ps *points.Points, hash uint64) bool {
	if ti.snapshot == nil {
		return ti.throttleMetric(ps)
	}
	name := ps.Metric
	paths := ti.rejectedPaths.Load()
	found, path, _ := ti.snapshot.lookupAdmission(name, ti.fileExt, paths, hash)
	if found {
		return false
	}
	if _, isNew := ti.metricPathMutable(name, nil); !isNew {
		return false
	}

	// Recheck mutable directories and quota state even on a memo hit. A new
	// directory changes which namespace is charged for its potential child.
	var scratch [32]*trieNode
	if path != nil {
		dirs := path.dirs
		if path.next < len(name) {
			dirs = ti.snapshotOverlayDirs(name, path.next, append(scratch[:0], dirs...))
		}
		return ti.throttleUsage(ps, dirs) || ti.maxCreatesThrottle()
	}
	prefix, next := ti.snapshotDirectoryPrefix(name, scratch[:0])
	dirs := ti.snapshotOverlayDirs(name, next, prefix)
	if !ti.throttleUsage(ps, dirs) && !ti.maxCreatesThrottle() {
		return false
	}
	if len(name) <= rejectedMetricMaxName && len(prefix) <= rejectedMetricMaxDirs {
		ti.rememberRejectedPath(paths, name, hash, prefix, next)
	}
	return true
}

func (ti *trieIndex) rememberRejectedPath(paths *rejectedMetricPaths, name string, hash uint64, dirs []*trieNode, next int) {
	if paths == nil {
		paths = new(rejectedMetricPaths)
		if !ti.rejectedPaths.CompareAndSwap(nil, paths) {
			paths = ti.rejectedPaths.Load()
		}
	}
	slot := &paths[hash&(rejectedMetricSlots-1)]
	if slot.seen.Load() != hash {
		// Defer allocating an entry until a rejected hash repeats. A hash
		// collision here can cause an early fill but never a false hit.
		slot.seen.Store(hash)
		return
	}
	slot.path.Store(&rejectedMetricPath{name: strings.Clone(name), dirs: slices.Clone(dirs), next: next})
}
