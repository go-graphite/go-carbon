package carbonserver

import (
	"context"
	"runtime"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-whisper"
	"go.uber.org/zap"
)

// addNativeQuotaMetrics includes names that only exist in the native archive
// in the existing quota trie. Logical sizes use the configured retention grid;
// shared part bytes have no per-metric owner.
func (u *fileListUpdate) addNativeQuotaMetrics() {
	native := u.listener.nativeArchive
	if native == nil || !native.unionClassic || u.trieIdx == nil || !u.listener.isQuotaEnabled() {
		return
	}
	err := native.reader.VisitPolicies(context.Background(), func(name string, policy sealrollup.Config) error {
		if _, missing := u.trieIdx.metricPath(name, nil); !missing {
			return nil
		}
		var points int64
		for _, archive := range policy.Archives {
			points += archive.Count
		}
		logical := whisper.MetadataSize + int64(len(policy.Archives))*whisper.ArchiveInfoSize + points*whisper.PointSize
		_, err := u.trieIdx.insert(metricStoreVirtualPath(name), logical, 0, points, 0)
		if err == nil {
			u.metricsKnown++
		}
		return err
	})
	if err != nil {
		u.logger.Error("index native quota metrics", zap.Error(err))
	}
}

// Use the classic quota counters for both native and fallback Render rows.
func (listener *CarbonserverListener) accountNativeRender(name string, values int, literal bool) {
	index := listener.CurrentFileIndex()
	if index == nil || index.trieIdx == nil || !listener.trieIndex {
		return
	}
	trie := index.trieIdx
	node := trie.mutableFileNode(name)
	if node == nil && trie.snapshot != nil {
		snapshot := trie.snapshot
		defer runtime.KeepAlive(snapshot)
		key, err := encodeSnapshotPath(nil, metricStoreVirtualPath(name))
		if err != nil {
			return
		}
		row, found, err := snapshot.index.Get(key)
		if err == nil && found {
			node, _ = snapshot.fileNode(name, row)
		}
	}
	if node != nil {
		if literal {
			node.incrementReadHitsMetric()
		}
		node.incrementReadBytesMetric(int64(values) * whisper.PointSize)
	}
}
