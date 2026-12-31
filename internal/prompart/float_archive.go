package prompart

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Archive data retains its UTC-day envelope for encoding and expiry. The
// generation manifest identifies parts written as narrower TSDB read blocks.
type archiveBlockRef struct {
	OutOfOrder bool `json:",omitempty"`
	// Reassembled blocks keep the limit accounting order of their fragments.
	// Their unused on-disk series refs record how many source rows each row replaces.
	Reassembled bool `json:",omitempty"`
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
