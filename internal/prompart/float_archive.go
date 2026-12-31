package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// Archive data retains its UTC-day envelope for encoding and expiry. The
// generation manifest identifies parts written as narrower TSDB read blocks.
type archiveBlockRef struct {
	OutOfOrder bool `json:",omitempty"`
	// Reassembled blocks keep the limit accounting order of their fragments.
	// Their unused on-disk series refs record how many source rows each row replaces.
	Reassembled bool `json:",omitempty"`
	mount       *floatArchiveMount
}

func archiveStorageBounds(t int64) sourceBounds {
	start := t - t%dayMS
	if start > t {
		if start < math.MinInt64+dayMS {
			return sourceBounds{}
		}
		start -= dayMS
	}
	if start > math.MaxInt64-dayMS {
		return sourceBounds{}
	}
	return sourceBounds{MinTime: start, MaxTime: start + dayMS}
}

func (b *sealedBlock) setArchiveBlock(ref archiveBlockRef) error {
	d := &b.parts[0].desc
	start := ownerChunkRangeStart(d.MinMS)
	end := ownerChunkRangeEnd(d.MinMS)
	day := archiveStorageBounds(start)
	if day == (sourceBounds{}) || d.SourceBounds != day || d.MaxMS > end {
		return errors.New("archive part coverage differs from its logical block")
	}
	b.manifest.SourceBounds = sourceBounds{MinTime: start, MaxTime: end + 1}
	b.archiveBlock = &ref
	return nil
}

// All row shards of the in-order block share its first actual sample as the
// discovery lower bound, including shards from separate archive publications.
func archiveLabelStarts(blocks []sealedBlock, plan selectPlan) map[int64]int64 {
	minima := make(map[int64]int64)
	for _, block := range blocks {
		if block.archiveBlock == nil || block.archiveBlock.OutOfOrder || !plan.matchesBlock(block) {
			continue
		}
		start := block.manifest.SourceBounds.MinTime
		sampleStart := block.parts[0].desc.MinMS
		if minimum, ok := minima[start]; !ok || sampleStart < minimum {
			minima[start] = sampleStart
		}
	}
	return minima
}

// A publication transaction can split one in-order TSDB block. Reassemble
// matching rows when a query touches more than one fragment. The second
// result reports whether the writable data also belongs to a split block.
func archiveFragmentRanges(blocks, writable []sealedBlock, plan selectPlan) (map[int64]bool, bool) {
	first := make(map[int64]uint64)
	var split map[int64]bool
	for _, block := range blocks {
		if block.archiveBlock == nil || block.archiveBlock.OutOfOrder || !plan.matchesBlock(block) {
			continue
		}
		start := block.manifest.SourceBounds.MinTime
		seq := block.parts[0].desc.Source.Seq
		if previous, ok := first[start]; block.archiveBlock.Reassembled || ok && previous != seq {
			if split == nil {
				split = make(map[int64]bool)
			}
			split[start] = true
		}
		first[start] = seq
	}
	joinWritable := false
	for start := range first {
		for _, block := range writable {
			bounds := block.manifest.SourceBounds
			if block.manifest.Tenant == plan.tenant && bounds.MinTime < start+ownerChunkRange && bounds.MaxTime > start {
				if split == nil {
					split = make(map[int64]bool)
				}
				split[start] = true
				joinWritable = true
				break
			}
		}
	}
	return split, joinWritable
}

func isArchiveFragment(block sealedBlock, split map[int64]bool, tenant string) bool {
	return block.archiveBlock != nil && !block.archiveBlock.OutOfOrder &&
		block.manifest.Tenant == tenant && split[block.manifest.SourceBounds.MinTime]
}

// OpenFloatArchive authenticates a committed archive before any of its
// inputs can be retired.
func OpenFloatArchive(ctx context.Context, dir string, id v2part.PartID, first, last uint64, indexed bool) (FloatSeal, error) {
	return openFloatSeal(ctx, dir, "", id, first, last, indexed, floatArchiveStream)
}

// OpenRetiredFloatSeal verifies the original seal manifest for journal
// recovery. Its sample files are covered by a verified archive.
func OpenRetiredFloatSeal(dir string, id v2part.PartID, first, last uint64) (FloatSeal, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return FloatSeal{}, err
	}
	defer root.Close()
	_, digest, err := readFloatSealManifest(root, id, first, last, floatIntakeStream)
	return FloatSeal{manifestDigest: digest}, err
}

// RetireFloatSeal removes only sample payloads and derivative indexes. The
// seal manifest and latest-point checkpoint still bind journal recovery.
func RetireFloatSeal(dir, indexes string, id v2part.PartID, first, last uint64) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	m, _, err := readFloatSealManifest(root, id, first, last, floatIntakeStream)
	if err != nil || len(m.Parts) == 0 {
		return err
	}
	var indexRoot *os.Root
	if indexRoot, err = os.OpenRoot(indexes); err == nil {
		defer indexRoot.Close()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, name := range m.Parts {
		if err := root.RemoveAll(name); err != nil {
			return err
		}
		if indexRoot != nil {
			var digest v2part.Digest
			_, _ = hex.Decode(digest[:], []byte(name))
			if err := indexRoot.Remove(floatIndexCheckpointName(digest)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	err = syncDirectory(root)
	if indexRoot != nil {
		err = errors.Join(err, syncDirectory(indexRoot))
	}
	return err
}

// InstallFloatArchive replaces a prefix of recent sealed blocks without
// touching newer seals or the head. Queries pin either complete inventory.
func (r *Reader) InstallFloatArchive(archive FloatSeal, count int) error {
	r.lockInventory()
	start, end := r.floatArchived, r.floatArchived+count
	retired := slices.Clone(r.blocks[start:end])
	r.blocks = slices.Replace(r.blocks, start, end, archive.blocks...)
	r.floatArchived += len(archive.blocks)
	r.floatSealed += len(archive.blocks) - count
	r.activeRetireVersion++
	r.unlockInventory()

	var err error
	for _, block := range retired {
		err = errors.Join(err, block.close())
	}
	return err
}

// A mount records the exact manifest and full part count, including parts
// that may later be removed by retention. It is shared by the read blocks.
type floatArchiveMount struct {
	id    CompactArchiveIdentity
	count int
}

func (s FloatSeal) bindArchive(m floatSealManifest) error {
	if len(s.blocks) == 0 || len(m.ArchiveBlocks) == 0 {
		return nil
	}
	raw, err := compactCatalogManifest(m)
	if err != nil {
		return err
	}
	mount := &floatArchiveMount{CompactArchiveIdentity{m.Source.MinOrder, m.Source.MaxOrder, sha256.Sum256(raw)}, len(m.Parts)}
	for i := range s.blocks {
		s.blocks[i].archiveBlock.mount = mount
	}
	return nil
}

// PinClosedFloatArchiveSpan rechecks exact mounts and overlapping archive,
// seal and head windows. The caller also pins admission while using the result.
func (r *Reader) PinClosedFloatArchiveSpan(plan FloatArchiveCompaction, floor func(string) int64) (func(), bool) {
	window := sourceWindow{plan.start, ownerChunkRangeEnd(plan.start)}
	for tenant := range plan.groups {
		if floor(tenant) <= window.end {
			return nil, false
		}
	}
	r.mu.RLock()
	if r.closedFloatArchiveSpan(plan, window) {
		return r.mu.RUnlock, true
	}
	r.mu.RUnlock()
	return nil, false
}

func (r *Reader) closedFloatArchiveSpan(plan FloatArchiveCompaction, window sourceWindow) bool {
	blocks := r.snapshotBlocks()
	next := 0
	for i := 0; i < len(blocks); {
		if next < len(plan.children) && i < r.floatArchived {
			if n := mountedArchiveParts(blocks[i:r.floatArchived], plan.source.Incarnation, plan.children[next]); n != 0 {
				next++
				i += n
				continue
			}
		}
		b := blocks[i].manifest
		if next != 0 && next < len(plan.children) ||
			len(plan.groups[b.Tenant]) != 0 && window.overlaps(b.SourceBounds.MinTime, b.SourceBounds.MaxTime-1) {
			return false
		}
		i++
	}
	return next == len(plan.children)
}

// ReplaceFloatArchives opens and authenticates a merged archive before
// changing the reader. The catalog caller supplies the exact child identities
// in journal order and keeps their committed directories available.
func (r *Reader) ReplaceFloatArchives(ctx context.Context, dir string, owner v2part.PartID,
	merged CompactArchiveIdentity, children []CompactArchiveIdentity, indexed bool,
) (err error) {
	if len(children) < 2 || children[0].First != merged.First || children[len(children)-1].Last != merged.Last {
		return ErrS3CatalogCoverage
	}
	archive, err := OpenFloatArchive(ctx, dir, owner, merged.First, merged.Last, indexed)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, archive.Close()) }()
	if mountedArchiveParts(archive.blocks, owner, merged) != len(archive.blocks) || len(archive.blocks) == 0 {
		return ErrS3Corrupt
	}
	r.lockInventory()
	defer r.unlockInventory()
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.blocks == nil {
		return os.ErrClosed
	}
	archived := r.blocks[:r.floatArchived]
	start, end := len(archived), 0
	for i, block := range archived {
		source := block.parts[0].desc.Source
		if !block.uploaded && source.Incarnation == owner && source.MinOrder <= merged.Last && source.MaxOrder >= merged.First {
			start, end = min(start, i), i+1
		}
	}
	if start >= end {
		return ErrS3CatalogCoverage
	}
	if mountedArchiveParts(archived[start:end], owner, merged) == end-start {
		return nil // A retry after the reader already adopted this manifest.
	}
	next, last := start, merged.First-1
	for _, child := range children {
		n := mountedArchiveParts(archived[next:end], owner, child)
		if child.First-1 != last || n == 0 {
			return ErrS3CatalogCoverage
		}
		next, last = next+n, child.Last
	}
	if next != end {
		return ErrS3CatalogCoverage
	}

	retired := slices.Clone(archived[start:end])
	r.blocks = slices.Replace(r.blocks, start, end, archive.blocks...)
	delta := len(archive.blocks) - (end - start)
	r.floatArchived += delta
	r.floatSealed += delta
	r.activeRetireVersion++
	if r.caches != nil {
		r.caches.expireFloatParts(retired)
	}
	archive.blocks = retired // Release the previous mounts after unlocking.
	return nil
}

func mountedArchiveParts(blocks []sealedBlock, owner v2part.PartID, id CompactArchiveIdentity) int {
	if len(blocks) == 0 || blocks[0].archiveBlock == nil {
		return 0
	}
	mount := blocks[0].archiveBlock.mount
	if mount == nil || mount.id != id || mount.count > len(blocks) {
		return 0
	}
	for _, block := range blocks[:mount.count] {
		if block.uploaded || block.parts[0].desc.Source.Incarnation != owner ||
			block.archiveBlock == nil || block.archiveBlock.mount != mount {
			return 0
		}
	}
	return mount.count
}

// HasSamplesBefore checks whether adopting a cutover would mask native
// samples that this owner already acknowledged.
func (r *Reader) HasSamplesBefore(tenant string, timestamp int64) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, block := range r.snapshotBlocks() {
		if block.manifest.Tenant != tenant {
			continue
		}
		for _, part := range block.parts {
			minimum := part.desc.MinMS
			if part.live != nil {
				minimum = block.manifest.SourceBounds.MinTime
			}
			if minimum < timestamp {
				return true
			}
		}
	}
	return false
}

func (s FloatSeal) BlockCount() int { return len(s.blocks) }
