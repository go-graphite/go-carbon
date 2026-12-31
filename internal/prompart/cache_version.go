package prompart

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"strconv"
	"sync"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// A process restart invalidates all results, even if it reopens the same files.
var cacheProcessEpoch = sync.OnceValue(rand.Text)

type cacheVersions struct {
	enabled  bool
	once     sync.Once
	byTenant map[string][sha256.Size]byte
}

// CacheVersion identifies an open tenant snapshot. The part descriptors
// identify the verified files, including their source block and sample
// data. Pinned S3 inventories also bind the verified manifest digest.
// A newly opened snapshot can therefore reject old reads of changed
// tenants while retaining reads of identical tenants within this process.
// S3 discovery resets the memoized inventory when a refresh adds commits.
func (r *Reader) CacheVersion(tenant string, maxSamples int64) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.versions.enabled {
		return ""
	}

	blocks := r.snapshotBlocks()
	if blocks == nil {
		return ""
	}

	r.versions.once.Do(func() {
		hashes := make(map[string]hash.Hash)
		for _, block := range blocks {
			pin := block.manifestPin
			if len(block.manifest.Parts) == 0 && pin == (v2part.Digest{}) {
				continue
			}
			h := hashes[block.manifest.Tenant]
			if h == nil {
				h = sha256.New()
				hashes[block.manifest.Tenant] = h
			}
			if pin != (v2part.Digest{}) {
				_, _ = h.Write([]byte("s3:"))
				_, _ = h.Write(pin[:])
			}
			for _, part := range block.manifest.Parts {
				// Each canonical descriptor is exactly 64 hex digits.
				_, _ = h.Write([]byte(part.Descriptor))
			}
		}
		r.versions.byTenant = make(map[string][sha256.Size]byte, len(hashes))
		for tenant, h := range hashes {
			r.versions.byTenant[tenant] = [sha256.Size]byte(h.Sum(nil))
		}
	})

	// Bind the version to the tenant, including tenants with no parts.
	// maxSamples is part of the opaque version because the wire limit key
	// contains only the fetch limits.
	inventory := r.versions.byTenant[tenant]
	var policy [sha256.Size + 22]byte
	n := copy(policy[:], inventory[:])
	key := strconv.AppendInt(policy[:n], maxSamples, 10)
	key = append(key, '/')
	h := sha256.New()
	_, _ = h.Write(key)
	_, _ = h.Write([]byte(tenant))
	return cacheProcessEpoch() + "-" + hex.EncodeToString(h.Sum(nil)) + "/0"
}
