package v2daemon

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

// ValidateWriterSealCache is shared by check-config and store open.
func (cfg PrometheusConfig) ValidateWriterSealCache() error {
	if cfg.WriterSealCacheBytes < 0 {
		return errors.New("Prometheus writer-seal-cache-bytes must be non-negative")
	}
	if cfg.WriterSealCacheBytes == 0 {
		return nil
	}
	if cfg.IntakeCheckpointPrefix == "" || cfg.RemoteRetention.Enabled() && !cfg.managedCompactReclaim() ||
		cfg.reclaim != nil && cfg.CompactCatalogPrefix == "" {
		return errors.New("Prometheus writer-seal-cache-bytes requires S3 intake checkpoints and supports reclamation only through managed compact enrollment")
	}
	if cfg.Archive != nil && cfg.CompactCatalogPrefix == "" {
		return errors.New("Prometheus writer-seal-cache-bytes requires compact-catalog-prefix with local archiving")
	}
	return nil
}

type promWriterCache struct {
	budget  uint64
	through uint64
	bytes   uint64
	seals   []promCachedSeal
}

type promCachedSeal struct {
	file   promRecoveryFile
	first  uint64
	bytes  uint64
	access *atomic.Int64
}

func (c *promWriterCache) oldestSeal() int {
	oldest := 0
	for i := 1; i < len(c.seals); i++ {
		if c.seals[i].access.Load() < c.seals[oldest].access.Load() {
			oldest = i
		}
	}
	return oldest
}

func promWriterSealBytes(dir string) (uint64, error) {
	var size uint64
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// The root holds the manifest and markers needed for recovery.
		if entry.IsDir() || filepath.Dir(path) == dir {
			return nil
		}
		info, err := entry.Info()
		if err == nil {
			size += (uint64(info.Size()) + 4095) &^ 4095
		}
		return err
	})
	return size, err
}

// Only the checkpoint's verified frontier can move bytes out of the outbox.
// The publication worker owns the cache, including on its final close pass.
func (p *PrometheusStore) trimWriterCache(ctx context.Context) error {
	cache := p.writerCache
	outbox := p.blockPublication
	target := outbox.checkpoint.Load()
	if cache.through < target {
		files, err := promCommittedFiles(p.parts, "seal", true)
		if err != nil {
			return err
		}
		// Checkpoint directories share the seal sequences. Leave the journal
		// retirement record and any full checkpoint in the checkpoint root.
		for _, file := range files {
			if file.sequence < cache.through {
				continue
			}
			if file.sequence >= target {
				break
			}
			if err := os.RemoveAll(p.checkpointDir(file.sequence)); err != nil {
				return err
			}
		}
		if err := syncPrometheusDir(p.checkpoints); err != nil {
			return err
		}

		for _, file := range files {
			if file.sequence <= cache.through {
				continue
			}
			if file.sequence > target {
				break
			}
			bytes, err := promWriterSealBytes(file.path)
			if err != nil {
				return err
			}
			if bytes != 0 {
				first := cache.through + 1
				if p.archive.compact != nil {
					// A restored compact owner may have no loose seal
					// directories before its first local cache entry.
					first, err = prompart.LocalFloatGenerationFirst(file.path, p.id, file.sequence, false)
					if err != nil {
						return err
					}
				}
				access := new(atomic.Int64)
				access.Store(time.Now().UnixNano())
				p.reader.TrackCachedIntakeSeal(file.sequence, access)
				cache.seals = append(cache.seals, promCachedSeal{file, first, bytes, access})
				cache.bytes += bytes
			}
			cache.through = file.sequence
		}
	}
	// Only this worker removes native payloads in cache mode, including
	// those made redundant by a successfully published compact archive.
	var archived uint64
	if p.archive.compact != nil {
		archived = p.archive.compact.through.Load()
	}
	for len(cache.seals) != 0 && (cache.bytes > cache.budget || cache.seals[0].file.sequence <= archived) {
		i := 0
		if cache.seals[0].file.sequence > archived {
			i = cache.oldestSeal()
		}
		seal := cache.seals[i]
		if err := p.evictWriterSeal(ctx, seal); err != nil {
			return err
		}
		cache.seals = slices.Delete(cache.seals, i, i+1)
		cache.bytes -= seal.bytes
	}
	return nil
}

func (p *PrometheusStore) evictWriterSeal(ctx context.Context, seal promCachedSeal) error {
	last := seal.file.sequence
	indexes := p.checkpointDir(last)
	catalog := p.archive.compact
	if catalog != nil && catalog.managed {
		// The reader switched to the archive before this frontier moved.
		// The loose objects can now disappear independently of the cache.
		if last <= catalog.through.Load() {
			return prompart.RetireFloatSeal(seal.file.path, indexes, p.id, seal.first, last)
		}
	}
	err := p.blockPublication.publisher.EvictCachedIntakeSeal(ctx, p.reader, seal.file.path,
		indexes, p.id, seal.first, last, p.indexed)
	if err != nil && catalog != nil && catalog.managed && last <= catalog.through.Load() {
		// Publication can win while an LRU eviction is verifying the seal.
		return prompart.RetireFloatSeal(seal.file.path, indexes, p.id, seal.first, last)
	}
	return err
}

type promRemoteCheckpoint struct {
	ref       prompart.IntakeRetiredLink
	increment prompart.IntakeCheckpointIncrement
}

// A cold start discovers the small references from the authenticated chain.
// Recovery consumes the actual checkpoint payloads in sequence.
func (p *PrometheusStore) readWriterCheckpoint(ctx context.Context, last uint64) ([]byte, bool, error) {
	raw, compressed, err := readPromCheckpoint(filepath.Join(p.checkpointDir(last), promCheckpointName))
	if !errors.Is(err, os.ErrNotExist) || p.journalLease == nil || last > p.checkpointRemote {
		return raw, compressed, err
	}
	if p.remoteCheckpoints == nil {
		p.remoteCheckpoints = make(map[uint64]promRemoteCheckpoint)
		frontier := p.journalLease.CheckpointFrontier()
		if err := p.walkIntakeCheckpoints(ctx, frontier, p.rememberRemoteCheckpoint); err != nil {
			p.remoteCheckpoints = nil
			return nil, false, err
		}
	}
	ref, ok := p.remoteCheckpoints[last]
	if !ok {
		return nil, false, err
	}
	pub := p.blockPublication.publisher
	if ref.increment.Through == 0 {
		raw, err = pub.ReadIntakeCheckpoint(ctx, p.checkpointPrefix, p.id, last, ref.ref.Digest, promCheckpointLimit)
	} else {
		var body []byte
		body, err = pub.ReadIntakeCheckpointIncrement(ctx, p.checkpointPrefix, p.id, ref.increment, promCheckpointLimit)
		if err == nil {
			_, raw, err = p.recoveryCheckpointCodec.Decode(p.checkpointScope, ref.increment, body, promCheckpointLimit)
		}
	}
	return raw, false, err
}

func (p *PrometheusStore) rememberRemoteCheckpoint(ref prompart.IntakeRetiredLink, increment prompart.IntakeCheckpointIncrement, _ []byte) error {
	p.remoteCheckpoints[ref.Through] = promRemoteCheckpoint{ref, increment}
	return nil
}
