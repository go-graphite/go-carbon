package prompart

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
)

type s3PublicationDiscovery struct {
	source  *s3ReadSource
	prefix  string
	timeout time.Duration
	loaded  map[string]struct{}
	catalog *s3CatalogDiscovery
}

func (r *Reader) startPublicationRefresh(d *s3PublicationDiscovery, interval time.Duration) {
	if interval == 0 {
		interval = time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.stopPublicationRefresh = func() {
		cancel()
		<-done
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := d.refresh(ctx, r, 1); err != nil && ctx.Err() == nil {
					if errors.Is(err, ErrS3CatalogCoverage) && d.catalog == nil {
						r.setCatalogCoverageError(err)
					}
					slog.Warn("refresh Prometheus S3 publications", "error", err)
				}
			}
		}
	}()
}

// Refresh opens all newly committed inventories before exposing any of them.
// A failed refresh leaves the previous snapshot available to queries.
func (d *s3PublicationDiscovery) refresh(ctx context.Context, r *Reader, sealWorkers int) (err error) {
	if d.source.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.Refresh)
		defer func() { d.source.metrics.FinishObject(prommetrics.Refresh, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	if d.catalog != nil {
		return d.refreshCatalog(ctx, r, sealWorkers)
	}
	var blocks []sealedBlock
	defer func() {
		if err != nil {
			for _, block := range blocks {
				err = errors.Join(err, block.close())
			}
		}
	}()
	var loaded []string
	for _, kind := range []string{blockCommitRoot, sealCommitRoot} {
		prefix := kind + d.prefix + "/"
		seal := kind == sealCommitRoot
		keys, err := d.source.listUploadSlots(ctx, prefix, seal)
		if err != nil {
			return err
		}
		slices.Sort(keys)
		for i, key := range keys {
			if i != 0 && keys[i-1] == key {
				return fmt.Errorf("%w: repeated publication key %q", ErrS3Corrupt, key)
			}
		}
		if seal {
			opened, seals, err := d.openSeals(ctx, prefix, keys, sealWorkers)
			if err != nil {
				return err
			}
			blocks = append(blocks, opened...)
			loaded = append(loaded, seals...)
			continue
		}
		for _, key := range keys {
			if _, found := d.loaded[key]; found {
				continue
			}
			owner, id, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
			pin, err := d.source.readUploadSlot(ctx, key)
			if err != nil {
				return err
			}
			block, err := d.source.openUploadPublication(ctx, key, pin, owner, id)
			if err != nil {
				return err
			}
			blocks = append(blocks, block)
			loaded = append(loaded, key)
		}
	}
	if len(loaded) == 0 {
		return nil
	}
	r.lockInventory()
	defer r.unlockInventory()
	known := make(map[[2]string]struct{})
	for _, block := range r.blocks {
		if block.manifest.Block != "" {
			known[[2]string{block.manifest.Tenant, block.manifest.Block}] = struct{}{}
		}
	}
	for _, block := range blocks {
		if block.manifest.Block == "" {
			continue
		}
		id := [2]string{block.manifest.Tenant, block.manifest.Block}
		if _, ok := known[id]; ok {
			return fmt.Errorf("%w: duplicate block %q for tenant %q", ErrS3Corrupt, id[1], id[0])
		}
		known[id] = struct{}{}
	}
	r.blocks = append(r.blocks, blocks...)
	r.versions = cacheVersions{enabled: r.versions.enabled}
	// The static inventory keeps its existing query priority. Dynamic
	// inventories have a stable order across fresh opens and refreshes.
	start := len(r.blocks) - len(blocks)
	for start > 0 && r.blocks[start-1].publicationKey != "" {
		start--
	}
	slices.SortStableFunc(r.blocks[start:], func(a, b sealedBlock) int {
		return strings.Compare(a.publicationKey, b.publicationKey)
	})
	for _, key := range loaded {
		d.loaded[key] = struct{}{}
	}
	return nil
}

func (d *s3PublicationDiscovery) openSeals(ctx context.Context, prefix string, keys []string, workers int) ([]sealedBlock, []string, error) {
	type sealSlot struct {
		key, owner  string
		first, last uint64
		blocks      []sealedBlock
	}
	var seals []sealSlot
	var owner string
	var through uint64
	for _, key := range keys {
		identity, id, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
		if identity != owner {
			owner, through = identity, 0
		}
		last, _ := strconv.ParseUint(id, 10, 64) // The listing validates seal keys.
		if _, found := d.loaded[key]; !found {
			seals = append(seals, sealSlot{key: key, owner: owner, first: through + 1, last: last})
		}
		// The predecessor is part of the sorted inventory even if it is
		// already mounted or finishes opening after this seal.
		through = last
	}
	err := openParts(ctx, len(seals), workers, func(ctx context.Context, i int) error {
		seal := &seals[i]
		pin, err := d.source.readUploadSlot(ctx, seal.key)
		if err != nil {
			return err
		}
		seal.blocks, err = d.source.openSealPublication(ctx, seal.key, pin, seal.owner, seal.first, seal.last)
		return err
	})
	var blocks []sealedBlock
	loaded := make([]string, 0, len(seals))
	for _, seal := range seals {
		if err != nil {
			for _, block := range seal.blocks {
				err = errors.Join(err, block.close())
			}
		} else {
			blocks = append(blocks, seal.blocks...)
			loaded = append(loaded, seal.key)
		}
	}
	return blocks, loaded, err
}

func (s *s3ReadSource) openUploadPublication(ctx context.Context, key string, pin v2part.Digest, tenantKey, id string) (sealedBlock, error) {
	m, err := s.readManifest(ctx, key, pin)
	if err != nil {
		return sealedBlock{}, err
	}
	if m.Block != id || uploadTenantKey(m.Tenant) != tenantKey {
		return sealedBlock{}, fmt.Errorf("%w: inconsistent upload identity for %q", ErrS3Corrupt, key)
	}
	block, err := openInventoryParts(ctx, m, func(ctx context.Context, entry inventoryPart) (sealedPart, error) {
		return s.openPart(ctx, key, pin, m, entry)
	})
	block.uploaded, block.manifestPin, block.publicationKey = true, pin, key
	return block, err
}

func (s *s3ReadSource) openSealPublication(ctx context.Context, key string, pin v2part.Digest, owner string, first, last uint64) (_ []sealedBlock, err error) {
	return s.openFloatPublication(ctx, key, pin, owner, first, last, floatIntakeStream)
}

func (s *s3ReadSource) openFloatPublication(ctx context.Context, key string, pin v2part.Digest, owner string, first, last uint64, stream string) ([]sealedBlock, error) {
	return s.openFloatPublicationMode(ctx, key, pin, owner, first, last, stream, false)
}

type floatPublicationVerification uint8

const (
	floatVerifyBodies floatPublicationVerification = iota
	floatVerifyArchiveReceipts
	floatVerifySampleReceipt
	floatVerifyRetainedArchive
)

func (s *s3ReadSource) openFloatPublicationMode(ctx context.Context, key string, pin v2part.Digest,
	owner string, first, last uint64, stream string, recovery bool,
) ([]sealedBlock, error) {
	return s.openFloatPublicationWithVerification(ctx, key, pin, owner, first, last, stream, recovery, floatVerifyBodies, nil)
}

// Retained archives can authenticate index and sample objects independently
// using their descriptor. Manifest and descriptor bodies supply the inventory.
func (s *s3ReadSource) openFloatPublicationWithVerification(ctx context.Context, key string, pin v2part.Digest,
	owner string, first, last uint64, stream string, recovery bool, verification floatPublicationVerification, archiveObjects *[]compactArchiveObject,
) (_ []sealedBlock, err error) {
	var incarnation v2part.PartID
	_, _ = hex.Decode(incarnation[:], []byte(owner))
	raw, err := s.readPinned(ctx, pin, s3ObjectKey(key, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return nil, err
	}
	m, err := parseFloatSealManifest(raw, incarnation, first, last, stream)
	if err != nil {
		return nil, fmt.Errorf("%w: seal manifest for %q: %w", ErrS3Corrupt, key, err)
	}
	canonical, err := json.Marshal(m)
	if err != nil || !bytes.Equal(raw, append(canonical, '\n')) {
		return nil, fmt.Errorf("%w: noncanonical seal manifest for %q", ErrS3Corrupt, key)
	}
	archive := stream == floatArchiveStream
	if archive && (len(m.ArchiveBlocks) != len(m.Parts) || len(m.Late) != 0 || m.VerifiedArchive != nil) {
		return nil, fmt.Errorf("%w: invalid archive metadata for %q", ErrS3Corrupt, key)
	}
	// Compact archive manifests cannot reference loose-seal sidecars, and
	// the descriptors below reject frame tables. Record the exact closure
	// while opening the inventory; each worker writes its own part's entries.
	const objectsPerArchivePart = len(compactArchivePartKinds)
	var objects []compactArchiveObject
	if archiveObjects != nil && archive && verification != floatVerifyArchiveReceipts {
		objects = make([]compactArchiveObject, 1+len(m.Parts)*objectsPerArchivePart)
		objects[0] = compactArchiveObject{Pin: pin, Size: int64(len(raw))}
	}
	blocks := make([]sealedBlock, len(m.Parts))
	err = openLocalParts(ctx, len(blocks), func(ctx context.Context, i int) error {
		var digest v2part.Digest
		_, _ = hex.Decode(digest[:], []byte(m.Parts[i]))
		raw, err := s.readPinned(ctx, pin, s3ObjectKey(key, "descriptor", digest), digest, maxDescriptorBytes)
		if err != nil {
			return err
		}
		d, err := parsePartDescriptor(raw)
		if err != nil {
			return err
		}
		if d.Source != m.Source || d.Version != compactSourceVersion || d.Group != intakeGroup ||
			d.Series == 0 || d.Series != d.SourceRows || d.FrameTable != nil {
			return fmt.Errorf("%w: descriptor does not match seal %q", ErrS3Corrupt, key)
		}
		if objects != nil {
			o := objects[1+i*objectsPerArchivePart:]
			o[0] = compactArchiveObject{Pin: digest, Size: int64(len(raw))}
			for j, ref := range d.Files[:2] {
				o[j+1] = compactArchiveObject{Pin: ref.SHA256, Size: int64(ref.Bytes)}
			}
		}
		var confirmed bool
		if verification == floatVerifyArchiveReceipts && archive {
			confirmed, err = s.confirmArchivePart(ctx, key, d)
			if err != nil {
				return err
			}
		}
		out := sealedPart{desc: d}
		if verification == floatVerifyRetainedArchive && archive {
			for j, kind := range compactArchivePartKinds[1:] {
				ref := d.Files[j]
				object := compactRecoveryObject{s3ObjectKey(key, kind, ref.SHA256), int64(ref.Bytes), ref.SHA256}
				if err := s.checkCompactArchiveObject(ctx, object); err != nil {
					return err
				}
			}
		} else if !confirmed {
			out, err = s.openIndex(ctx, key, pin, d)
			if err != nil {
				return err
			}
			if verification == floatVerifySampleReceipt {
				err = s.verifyCompactCopyData(ctx, key, pin, &out)
			} else {
				err = s.openData(ctx, s.sealCache, key, pin, &out)
			}
			if err != nil {
				return err
			}
		}
		block := floatSealReadBlock(out, m.LabelBounds)
		block.manifestPin, block.publicationKey = pin, key
		blocks[i] = block
		if recovery {
			if err := s.verifyFloatRecoveryPart(ctx, key, d, m.Membership[m.Parts[i]], m.LateObjects[m.Parts[i]]); err != nil {
				return err
			}
		}
		if archive {
			return blocks[i].setArchiveBlock(m.ArchiveBlocks[m.Parts[i]])
		}
		if err := validateFloatSealLabelBounds(d, m.LabelBounds); err != nil {
			return fmt.Errorf("%w: seal %q: %w", ErrS3Corrupt, key, err)
		}
		return nil
	})
	seen := make(map[string]struct{}, len(blocks))
	if err == nil && !archive {
		for _, block := range blocks {
			tenant := block.manifest.Tenant
			if _, exists := seen[tenant]; exists {
				err = fmt.Errorf("%w: duplicate tenant in seal %q", ErrS3Corrupt, key)
				break
			}
			seen[tenant] = struct{}{}
		}
	}
	if err != nil {
		for _, block := range blocks {
			err = errors.Join(err, block.close())
		}
		return nil, err
	}
	if archiveObjects != nil {
		*archiveObjects = objects
	}
	return blocks, nil
}

func (s *s3ReadSource) confirmArchivePart(ctx context.Context, shard string, d partDescriptor) (bool, error) {
	for i, kind := range [...]string{"data", "index"} {
		ref := d.Files[i]
		ok, err := s.confirmObjectChecksum(ctx, s3ObjectKey(shard, kind, ref.SHA256), int64(ref.Bytes), ref.SHA256)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}
