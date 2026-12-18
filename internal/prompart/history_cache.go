package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	"github.com/go-graphite/go-carbon/mimirblocks"
)

type historyCacheKey struct{}

type historyCacheView struct {
	reader *HistoryReader
	tenant string
	blocks []*mimirblocks.Block
}

// BeginCacheRead pins the same visible snapshot for the Select and its cache
// version. A refresh or a deletion deadline may otherwise change visibility
// between computing a version and reading the samples.
func (r *HistoryReader) BeginCacheRead(ctx context.Context, tenant string, _ int64, maxSamples int64) (context.Context, string, func()) {
	view, version, release := r.cacheView(tenant, maxSamples)
	if version == "" {
		return ctx, "", release
	}
	return context.WithValue(ctx, historyCacheKey{}, view), version, release
}

// CacheVersion identifies the snapshot a new Select can currently read.
func (r *HistoryReader) CacheVersion(tenant string, maxSamples int64) string {
	_, version, release := r.cacheView(tenant, maxSamples)
	if release != nil {
		release()
	}
	return version
}

func (r *HistoryReader) cacheView(tenant string, maxSamples int64) (historyCacheView, string, func()) {
	if r == nil {
		return historyCacheView{}, "", nil
	}
	r.mu.RLock()
	mount, ok := r.tenants[tenant]
	if !ok {
		r.mu.RUnlock()
		return historyCacheView{}, "", nil
	}
	blocks, lease, err := mount.acquire()
	if err != nil {
		r.mu.RUnlock()
		return historyCacheView{}, "", nil
	}
	digest := mount.version
	if lease.generation != nil {
		digest = lease.generation.snapshot.Version(blocks)
	}
	policy := strconv.FormatInt(maxSamples, 10)
	if mount.hasCutover {
		policy += "/" + strconv.FormatInt(mount.cutoverMS, 10)
	}
	version := historyCacheVersion("history", digest, policy, tenant)
	return historyCacheView{reader: r, tenant: tenant, blocks: blocks}, version, func() {
		lease.release()
		r.mu.RUnlock()
	}
}

func historyCacheVersion(kind string, digest [sha256.Size]byte, first, second string) string {
	h := sha256.New()
	_, _ = h.Write(digest[:])
	_, _ = h.Write([]byte(first))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(second))
	return cacheProcessEpoch() + "-" + kind + "-" + hex.EncodeToString(h.Sum(nil)) + "/0"
}

// BeginCacheRead pins history and binds the sealed inventory when available.
// A mutable native source only permits Selects wholly before the cutover.
func (r CutoverReader) BeginCacheRead(ctx context.Context, tenant string, end, maxSamples int64) (context.Context, string, func()) {
	native := r.native.CacheVersion(tenant, maxSamples)
	if native == "" && end >= r.cutoverMS {
		return ctx, "", nil
	}
	ctx, history, release := r.history.BeginCacheRead(ctx, tenant, end, maxSamples)
	return ctx, r.cacheVersion(history, native), release
}

func (r CutoverReader) CacheVersion(tenant string, maxSamples int64) string {
	native := r.native.CacheVersion(tenant, maxSamples)
	if native == "" {
		return ""
	}
	history := r.history.CacheVersion(tenant, maxSamples)
	// Ensure the native side was unchanged while checking history.
	if native != r.native.CacheVersion(tenant, maxSamples) {
		return ""
	}
	return r.cacheVersion(history, native)
}

// CacheVersionBefore validates history-only reads when there is no version for
// the native side. The latest end must cover every dependency being validated.
func (r CutoverReader) CacheVersionBefore(tenant string, end, maxSamples int64) string {
	if end >= r.cutoverMS {
		return ""
	}
	return r.cacheVersion(r.history.CacheVersion(tenant, maxSamples), "")
}

func (r CutoverReader) cacheVersion(history, native string) string {
	if history == "" {
		return ""
	}
	digest := sha256.Sum256([]byte(history))
	return historyCacheVersion("cutover", digest, strconv.FormatInt(r.cutoverMS, 10), native)
}
