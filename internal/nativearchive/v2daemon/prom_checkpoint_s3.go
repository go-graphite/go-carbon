package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

type promCheckpointLink struct {
	first, last uint64
	prior       v2part.Digest
	digest      v2part.Digest
	manifest    v2part.Digest
}

func parsePromCheckpointLink(raw []byte, owner v2part.PartID, last uint64) (promCheckpointLink, error) {
	var link promCheckpointLink
	const header = len(promCheckpointRetirableMagic) + len(v2part.PartID{}) + 16 + 2*sha256.Size
	if len(raw) < header+sha256.Size || len(raw) > promCheckpointLimit {
		return link, errPromCheckpoint
	}
	body := raw[:len(raw)-sha256.Size]
	link.digest = sha256.Sum256(body)
	if !bytes.Equal(link.digest[:], raw[len(body):]) {
		return link, errPromCheckpoint
	}
	in := &promCheckpointInput{raw: body}
	magic := string(in.bytes(len(promCheckpointRetirableMagic)))
	id := in.bytes(len(owner))
	link.first = binary.LittleEndian.Uint64(in.bytes(8))
	link.last = binary.LittleEndian.Uint64(in.bytes(8))
	copy(link.prior[:], in.bytes(sha256.Size))
	copy(link.manifest[:], in.bytes(sha256.Size))
	if (magic != promCheckpointRetirableMagic && magic != promCheckpointPinnedMagic) || !bytes.Equal(id, owner[:]) ||
		link.first == 0 || last < link.first || last == ^uint64(0) || link.last != last ||
		(link.first == 1) != (link.prior == (v2part.Digest{})) || link.manifest == (v2part.Digest{}) {
		return link, errPromCheckpoint
	}
	return link, nil
}

func (p *PrometheusStore) publishIntakeCheckpoints(ctx context.Context, target uint64) error {
	outbox := p.blockPublication
	if !outbox.checkpointMu.TryLock() {
		return nil // A full-base preparation is holding this frontier.
	}
	defer outbox.checkpointMu.Unlock()
	frontier := p.journalLease.CheckpointFrontier()
	if frontier.Checkpoint >= target {
		return nil
	}
	var codec prompart.IntakeCheckpointCodec
	defer codec.Close()
	// The seal worker may be staging the next seal in the same directory.
	seals, err := promCommittedFiles(p.parts, "seal")
	if err != nil {
		return err
	}
	for _, seal := range seals {
		last := seal.sequence
		if last <= frontier.Checkpoint || last > target {
			continue
		}
		raw, _, err := readPromCheckpoint(filepath.Join(p.checkpointDir(last), promCheckpointName))
		if err != nil {
			return err
		}
		link, err := parsePromCheckpointLink(raw, p.id, last)
		if err != nil {
			return err
		}
		if link.first-1 != frontier.Checkpoint || link.prior != frontier.Digest {
			return fmt.Errorf("%w: S3 checkpoint link through %d does not extend the published chain", errPromCheckpoint, last)
		}
		var increment prompart.IntakeCheckpointIncrement
		storedBytes := len(raw)
		if p.checkpointIncrementalWrites && link.first != 1 {
			anchor, body, err := codec.Encode(p.checkpointScope, p.journalLease.CheckpointEpoch(), last, frontier.Increment, raw)
			if err != nil {
				return err
			}
			// A small or incompressible delta may cost less in its original format.
			if len(body) < len(raw) {
				if err := outbox.publisher.PutIntakeCheckpointIncrement(ctx, p.checkpointPrefix, p.id, anchor, link.manifest, body); err != nil {
					return err
				}
				increment, storedBytes = anchor, len(body)
			}
		}
		if increment.Through == 0 {
			if err := outbox.publisher.PutIntakeCheckpoint(ctx, p.checkpointPrefix, p.id, last, link.digest, link.manifest, raw); err != nil {
				return err
			}
		}
		if err := p.journalLease.CommitCheckpoint(ctx, link.first, last, link.prior, link.digest, increment); err != nil {
			return err
		}
		outbox.checkpoint.Store(last)
		p.noteCompactCheckpoint(ctx, frontier, link, increment, raw, storedBytes)
		frontier.Checkpoint, frontier.Digest = last, link.digest
		if increment.Through != 0 {
			frontier.Increment = increment
		}
	}
	if frontier.Checkpoint != target {
		return fmt.Errorf("missing completed intake checkpoint at frontier %d", target)
	}
	return nil
}

// The journal lease pins the latest complete link. Walk its authenticated
// chain backward, then verify the journal suffix before restoring seals.
// A seal beyond the checkpoint is a replay boundary, not a second sample source.
func (p *PrometheusStore) restoreIntakeCheckpoint(ctx context.Context, requireExisting bool) error {
	frontier := p.journalLease.CheckpointFrontier()
	floor := frontier.Base.Through
	if floor != 0 {
		full, err := p.readFullCheckpoint(ctx, frontier.Base)
		if err != nil {
			return fmt.Errorf("read full checkpoint through %d: %w", floor, err)
		}
		p.fullCheckpoint = &full
		if !frontier.Base.Compact && frontier.Base.Catalog != (prompart.IntakeCatalogAnchor{}) {
			outbox := p.blockPublication
			if outbox.catalog == nil {
				return fmt.Errorf("%w: the owner checkpoint requires a managed catalog", prompart.ErrS3CatalogCoverage)
			}
			if err := outbox.publisher.VerifyCheckpointCatalog(ctx, outbox.catalog.prefix, p.id, frontier.Base.Catalog); err != nil {
				return err
			}
			if frontier.Base.FirstLoose != floor+1 {
				if err := outbox.publisher.VerifySealCommit(ctx, p.id, floor, full.manifest); err != nil {
					return err
				}
			}
		}
		if frontier.Base.Compact && p.archive.compact != nil && p.archive.compact.managed {
			if err := p.verifyCompactRecovery(ctx, frontier, full); err != nil {
				return err
			}
		}
	}
	catalog := p.archive.compact
	if frontier.Base.Compact && catalog == nil {
		return fmt.Errorf("%w: owner checkpoint requires compact-catalog-prefix", prompart.ErrS3CatalogCoverage)
	}
	if frontier.Base.Compact || catalog != nil && catalog.through.Load() != 0 {
		var anchor prompart.IntakeCatalogAnchor
		if frontier.Base.Compact {
			anchor = frontier.Base.Catalog
			p.archive.compactBaseThrough = anchor.Through
		}
		through, ends, kept, err := p.blockPublication.publisher.RestoreCompactCheckpointArchives(ctx, catalog.prefix, p.id,
			frontier.Checkpoint, anchor, frontier.RetainedBeforeMS, func(id prompart.CompactArchiveIdentity, keyed bool) string {
				dir := filepath.Join(p.archive.dir, promSequence("archive", id.Last))
				if keyed {
					dir = p.archive.identityPath(id)
					if p.archive.replacementPaths == nil {
						p.archive.replacementPaths = make(map[prompart.FloatGeneration]string)
					}
					p.archive.replacementPaths[prompart.FloatGeneration{First: id.First, Last: id.Last, Archive: true}] = dir
				}
				p.archive.compactFiles = append(p.archive.compactFiles, promRecoveryFile{path: dir, sequence: id.Last, first: id.First})
				return dir
			})
		if err != nil {
			return err
		}
		p.archive.compactRestoredThrough, p.archive.compactRetained = through, kept
		catalog.through.Store(through)
		p.reader.RestoreFloatSealEnds(ends)
	}
	if p.writerCache != nil {
		p.remoteCheckpoints = make(map[uint64]promRemoteCheckpoint)
	}
	if err := p.walkIntakeCheckpoints(ctx, frontier, func(ref prompart.IntakeRetiredLink, increment prompart.IntakeCheckpointIncrement, raw []byte) error {
		if p.writerCache != nil && ref.Through < frontier.Checkpoint {
			return p.rememberRemoteCheckpoint(ref, increment, raw)
		}
		return p.installIntakeCheckpoint(ref.Through, raw)
	}); err != nil {
		return err
	}
	return p.restoreIntakeCheckpointSuffix(ctx, requireExisting, frontier)
}

// A cursor names both representations of the checkpoint chain. Legacy
// links leave the newest compressed anchor unchanged.
type promCheckpointCursor struct {
	Through   uint64
	Digest    v2part.Digest
	Increment prompart.IntakeCheckpointIncrement
}

func checkpointCursor(frontier prompart.IntakeCheckpointFrontier) promCheckpointCursor {
	return promCheckpointCursor{frontier.Checkpoint, frontier.Digest, frontier.Increment}
}

func checkpointBaseCursor(base prompart.IntakeCheckpointBase) promCheckpointCursor {
	return promCheckpointCursor{Through: base.Through, Digest: base.Link}
}

type promCheckpointStep struct {
	Before, After promCheckpointCursor
	Manifest      v2part.Digest
	Proof         prompart.IntakeRetiredLink
}

func checkpointStep(link promCheckpointLink, prior, current prompart.IntakeCheckpointIncrement, raw []byte, storedBytes int, proof bool) promCheckpointStep {
	step := promCheckpointStep{
		Before:   promCheckpointCursor{link.first - 1, link.prior, prior},
		After:    promCheckpointCursor{link.last, link.digest, prior},
		Manifest: link.manifest,
		Proof:    prompart.IntakeRetiredLink{Through: link.last, Digest: link.digest},
	}
	if current.Through != 0 {
		step.After.Increment = current
		step.Proof.Digest, step.Proof.Compressed = current.Digest, true
	}
	if proof {
		step.Proof.First, step.Proof.Increment, step.Proof.BodyBytes = link.first, current, int64(storedBytes)
		if current.Through != 0 {
			step.Proof.BodyDigest = current.Digest
		} else {
			step.Proof.BodyDigest = sha256.Sum256(raw)
		}
	}
	return step
}

func (p *PrometheusStore) readCheckpointStep(ctx context.Context, at promCheckpointCursor, floor uint64,
	codec *prompart.IntakeCheckpointCodec, local, proof bool,
) (promCheckpointStep, []byte, error) {
	if err := p.journalLease.Check(ctx); err != nil {
		return promCheckpointStep{}, nil, err
	}
	if at.Increment.Through != 0 && at.Increment.Through <= floor {
		return promCheckpointStep{}, nil, fmt.Errorf("%w: compressed checkpoint anchor crosses the full base", errPromCheckpoint)
	}
	last, prior := at.Through, at.Increment
	pub := p.blockPublication.publisher
	var current prompart.IntakeCheckpointIncrement
	var raw []byte
	var storedBytes int
	var err error
	if last == prior.Through {
		current = prior
		var body []byte
		body, err = pub.ReadIntakeCheckpointIncrement(ctx, p.checkpointPrefix, p.id, current, promCheckpointLimit)
		storedBytes = len(body)
		if err == nil {
			prior, raw, err = codec.Decode(p.checkpointScope, current, body, promCheckpointLimit)
		}
	} else {
		if local {
			raw = p.readLocalCheckpointStep(at)
		}
		if raw == nil {
			raw, err = pub.ReadIntakeCheckpoint(ctx, p.checkpointPrefix, p.id, last, at.Digest, promCheckpointLimit)
		}
		storedBytes = len(raw)
	}
	if err != nil {
		return promCheckpointStep{}, nil, fmt.Errorf("read checkpoint through %d: %w", last, err)
	}
	link, err := parsePromCheckpointLink(raw, p.id, last)
	if err != nil || link.digest != at.Digest || link.first-1 < floor || prior.Through >= link.first {
		return promCheckpointStep{}, nil, fmt.Errorf("%w: S3 link through %d", errPromCheckpoint, last)
	}
	return checkpointStep(link, prior, current, raw, storedBytes, proof), raw, nil
}

func (p *PrometheusStore) readLocalCheckpointStep(at promCheckpointCursor) []byte {
	raw, _, err := readPromCheckpoint(filepath.Join(p.checkpointDir(at.Through), promCheckpointName))
	if err != nil {
		return nil
	}
	link, err := parsePromCheckpointLink(raw, p.id, at.Through)
	if err != nil || link.digest != at.Digest {
		return nil
	}
	return raw
}

func (p *PrometheusStore) walkIntakeCheckpoints(ctx context.Context, frontier prompart.IntakeCheckpointFrontier, visit func(prompart.IntakeRetiredLink, prompart.IntakeCheckpointIncrement, []byte) error) error {
	var codec prompart.IntakeCheckpointCodec
	defer codec.Close()
	at, base := checkpointCursor(frontier), checkpointBaseCursor(frontier.Base)
	for at.Through > base.Through {
		step, raw, err := p.readCheckpointStep(ctx, at, base.Through, &codec, false, p.archive.compact != nil && p.reclaim != nil)
		if err != nil {
			return err
		}
		var current prompart.IntakeCheckpointIncrement
		if step.Proof.Compressed {
			current = step.After.Increment
		}
		if err := visit(step.Proof, current, raw); err != nil {
			return err
		}
		at = step.Before
	}
	if at != base {
		return fmt.Errorf("%w: checkpoint suffix does not join the full base", errPromCheckpoint)
	}
	return nil
}

func (p *PrometheusStore) restoreIntakeCheckpointSuffix(ctx context.Context, requireExisting bool, frontier prompart.IntakeCheckpointFrontier) error {
	outbox, floor := p.blockPublication, frontier.Base.Through
	var journal uint64
	var err error
	if floor != 0 {
		journal, err = p.restoreJournalFrom(ctx, requireExisting, floor, frontier.Checkpoint)
	} else {
		if frontier.Checkpoint != 0 {
			if err := p.markJournalRetired(promJournalRetirement{through: frontier.Checkpoint, digest: frontier.Digest}); err != nil {
				return err
			}
		}
		journal, err = p.restoreJournalArchive(ctx, requireExisting)
	}
	if err != nil {
		return err
	}
	archivedThrough := p.archive.compactRestoredThrough
	if p.archive.compactRetained != nil {
		p.archive.compactTail = make(map[uint64]struct{})
	} else if floor != 0 || p.archive.compactRestoredThrough != 0 {
		archives, err := promCommittedFiles(p.archive.dir, "archive")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if len(archives) != 0 {
			archivedThrough = max(archivedThrough, archives[len(archives)-1].sequence)
		}
	}
	var through uint64
	if frontier.Base.FirstLoose != 0 {
		through = frontier.Base.FirstLoose - 1
	}
	if frontier.Base.FirstLoose != 0 && !frontier.Base.Compact {
		p.retainedSealStarts, err = outbox.publisher.RestoreRetiredCatalogSeals(ctx, outbox.catalog.prefix, p.id,
			frontier.Base, p.fullCheckpoint.manifest, archivedThrough, func(last uint64) string {
				return filepath.Join(p.parts, promSequence("seal", last))
			})
		if err != nil {
			return err
		}
		p.recoveryArchivedThrough = archivedThrough
	}
	seals, err := outbox.publisher.ListIntakeSealTail(ctx, p.id, through)
	if err != nil {
		return err
	}
	foundCheckpoint, foundBase := frontier.Checkpoint == through, floor == through
	for _, last := range seals {
		if last > journal {
			return fmt.Errorf("S3 seal %d is ahead of verified Prometheus journal %d", last, journal)
		}
		if err := p.journalLease.Check(ctx); err != nil {
			return err
		}
		dir := filepath.Join(p.parts, promSequence("seal", last))
		if last <= archivedThrough {
			if last <= p.archive.compactRestoredThrough {
				// A catalog commit can precede its owner CAS. Keep the
				// canonical manifest as a proof until the owner pins it.
				if err := outbox.publisher.RestoreIntakeSealReference(ctx, dir, p.id, through+1, last); err != nil {
					return fmt.Errorf("restore compact input seal %d: %w", last, err)
				}
			}
			// Recovery verifies and installs the local archive separately.
			// Its retired input keeps the manifest and remote publication pin.
			seal, err := prompart.OpenRetiredFloatSeal(dir, p.id, through+1, last)
			if err != nil {
				return fmt.Errorf("restore archived S3 seal %d: %w", last, err)
			}
			if err := outbox.publisher.VerifySealCommit(ctx, p.id, last, seal.ManifestDigest()); err != nil {
				return err
			}
		} else {
			restore := outbox.publisher.RestoreIntakeSeal
			if p.archive.compactRetained != nil {
				restore = outbox.publisher.RestoreCompactTailSeal
			} else if p.writerCache != nil && last <= frontier.Checkpoint {
				restore = outbox.publisher.RestoreIntakeSealReference
			}
			if err := restore(ctx, dir, p.id, through+1, last); err != nil {
				return fmt.Errorf("restore S3 seal %d: %w", last, err)
			}
		}
		if p.archive.compactTail != nil {
			p.archive.compactTail[last] = struct{}{}
		}
		through = last
		foundCheckpoint = foundCheckpoint || last == frontier.Checkpoint
		foundBase = foundBase || last == floor
	}
	if !foundBase {
		return fmt.Errorf("%w: missing S3 seal at full checkpoint frontier %d", errPromCheckpoint, floor)
	}
	if !foundCheckpoint {
		return fmt.Errorf("missing S3 seal at Prometheus intake checkpoint frontier %d", frontier.Checkpoint)
	}
	if floor != 0 {
		if err := p.markJournalRetired(promJournalRetirement{through: frontier.Checkpoint, digest: frontier.Digest}); err != nil {
			return err
		}
	}
	outbox.through.Store(through)
	return nil
}

func (p *PrometheusStore) installIntakeCheckpoint(last uint64, raw []byte) error {
	dir := p.checkpointDir(last)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := installVerifiedCheckpoint(filepath.Join(dir, promCheckpointName), bytes.NewReader(raw)); err != nil {
		return err
	}
	return syncPrometheusDir(p.checkpoints)
}

const promFullCheckpointName = "full-base"

func installVerifiedCheckpoint(path string, raw io.Reader) error {
	return writeVerifiedCheckpoint(path, func(dst io.Writer) error {
		_, err := io.Copy(dst, raw)
		return err
	})
}

func writeVerifiedCheckpoint(path string, write func(io.Writer) error) error {
	temp := path + ".tmp"
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	if err = write(f); err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	return syncPrometheusDir(filepath.Dir(path))
}
