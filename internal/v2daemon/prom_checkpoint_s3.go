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
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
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
	if magic != promCheckpointRetirableMagic || !bytes.Equal(id, owner[:]) ||
		link.first == 0 || last < link.first || last == ^uint64(0) || link.last != last ||
		(link.first == 1) != (link.prior == (v2part.Digest{})) || link.manifest == (v2part.Digest{}) {
		return link, errPromCheckpoint
	}
	return link, nil
}

func (p *PrometheusStore) publishIntakeCheckpoints(ctx context.Context, target uint64) error {
	outbox := p.blockPublication
	frontier := p.journalLease.CheckpointFrontier()
	if frontier.Checkpoint >= target {
		return nil
	}
	var codec prompart.IntakeCheckpointCodec
	defer codec.Close()
	seals, err := promRecoveryFiles(p.parts, "seal", true)
	if err != nil {
		return err
	}
	for _, seal := range seals {
		last := seal.sequence
		if last <= frontier.Checkpoint || last > target {
			continue
		}
		f, err := os.Open(filepath.Join(p.checkpointDir(last), promCheckpointName))
		if err != nil {
			return err
		}
		raw, err := io.ReadAll(io.LimitReader(f, promCheckpointLimit+1))
		if err = errors.Join(err, f.Close()); err != nil {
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
				increment = anchor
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
	outbox := p.blockPublication
	frontier := p.journalLease.CheckpointFrontier()
	var codec prompart.IntakeCheckpointCodec
	defer codec.Close()
	increment := frontier.Increment
	for last, digest := frontier.Checkpoint, frontier.Digest; last != 0; {
		if err := p.journalLease.Check(ctx); err != nil {
			return err
		}
		var raw []byte
		var err error
		if last == increment.Through {
			var body []byte
			body, err = outbox.publisher.ReadIntakeCheckpointIncrement(ctx, p.checkpointPrefix, p.id, increment, promCheckpointLimit)
			if err == nil {
				increment, raw, err = codec.Decode(p.checkpointScope, increment, body, promCheckpointLimit)
			}
		} else {
			raw, err = outbox.publisher.ReadIntakeCheckpoint(ctx, p.checkpointPrefix, p.id, last, digest, promCheckpointLimit)
		}
		if err != nil {
			return fmt.Errorf("read checkpoint through %d: %w", last, err)
		}
		link, err := parsePromCheckpointLink(raw, p.id, last)
		if err != nil || link.digest != digest || increment.Through >= link.first {
			return fmt.Errorf("%w: S3 link through %d", errPromCheckpoint, last)
		}
		if err := p.installIntakeCheckpoint(last, raw); err != nil {
			return err
		}
		last, digest = link.first-1, link.prior
	}
	if frontier.Checkpoint != 0 {
		if err := p.markJournalRetired(promJournalRetirement{through: frontier.Checkpoint, digest: frontier.Digest}); err != nil {
			return err
		}
	}
	journal, err := p.restoreJournalArchive(ctx, requireExisting)
	if err != nil {
		return err
	}
	seals, err := outbox.publisher.ListIntakeSeals(ctx, p.id)
	if err != nil {
		return err
	}
	var through uint64
	var foundCheckpoint = frontier.Checkpoint == 0
	for _, last := range seals {
		if last > journal {
			return fmt.Errorf("S3 seal %d is ahead of verified Prometheus journal %d", last, journal)
		}
		if err := p.journalLease.Check(ctx); err != nil {
			return err
		}
		dir := filepath.Join(p.parts, promSequence("seal", last))
		if err := outbox.publisher.RestoreIntakeSeal(ctx, dir, p.id, through+1, last); err != nil {
			return fmt.Errorf("restore S3 seal %d: %w", last, err)
		}
		through = last
		foundCheckpoint = foundCheckpoint || last == frontier.Checkpoint
	}
	if !foundCheckpoint {
		return fmt.Errorf("missing S3 seal at Prometheus intake checkpoint frontier %d", frontier.Checkpoint)
	}
	outbox.through.Store(through)
	return nil
}

func (p *PrometheusStore) installIntakeCheckpoint(last uint64, raw []byte) error {
	dir := p.checkpointDir(last)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	path := filepath.Join(dir, promCheckpointName)
	temp := path + ".tmp"
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	if _, err = f.Write(raw); err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	if err := syncPrometheusDir(dir); err != nil {
		return err
	}
	return syncPrometheusDir(p.checkpoints)
}
