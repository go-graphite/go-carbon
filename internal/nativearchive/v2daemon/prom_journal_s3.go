package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

const promJournalBinding = "journal-archive.json"

func (p *PrometheusStore) bindJournal(cfg *prompart.IntakeJournalConfig) error {
	path := filepath.Join(filepath.Dir(p.journal), promJournalBinding)
	var identity []byte
	if cfg != nil {
		identity, _ = json.Marshal([]string{cfg.Client.Region, cfg.Bucket, cfg.Prefix, cfg.Client.Endpoint})
	}
	old, err := os.ReadFile(path)
	if !errors.Is(err, fs.ErrNotExist) {
		if err != nil {
			return err
		}
		if cfg == nil || !bytes.Equal(old, identity) {
			return errors.New("cannot disable or change a bound Prometheus S3 journal")
		}
		return nil
	}
	if cfg == nil {
		return nil
	}
	for _, dir := range []string{p.parts, p.journal, p.checkpoints, p.archive.dir} {
		entries, err := os.ReadDir(dir)
		if errors.Is(err, fs.ErrNotExist) && dir == p.archive.dir {
			continue
		}
		if err != nil {
			return err
		}
		if len(entries) != 0 {
			return errors.New("Prometheus S3 journal requires an empty local owner root")
		}
	}
	temp := path + ".tmp"
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	_, err = f.Write(identity)
	if err == nil {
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

func (p *PrometheusStore) openJournalArchive(ctx context.Context, cfg *prompart.IntakeJournalConfig, blockPrefix string) error {
	if err := p.bindJournal(cfg); err != nil || cfg == nil {
		return err
	}
	journal := *cfg
	journal.Metrics = p.metrics
	archive, err := prompart.OpenIntakeJournal(ctx, journal)
	if err != nil {
		return err
	}
	p.journalGroupWindow = cfg.GroupWindow
	p.pipelineJournal = cfg.GroupPipeline
	p.journalGroupBytes = cfg.GroupMaxBytes
	if p.journalGroupBytes == 0 {
		p.journalGroupBytes = prompart.DefaultIntakeGroupBytes
	}
	if p.checkpointPrefix == "" {
		p.journalLease, err = archive.Claim(ctx)
	} else {
		binding, _ := json.Marshal([]string{p.checkpointPrefix, blockPrefix})
		scope, _ := json.Marshal([]string{cfg.Client.Region, cfg.Client.Endpoint, cfg.Bucket, cfg.Prefix, blockPrefix, p.checkpointPrefix})
		p.checkpointScope = sha256.Sum256(scope)
		p.journalLease, err = archive.ClaimCheckpoint(ctx, sha256.Sum256(binding), p.id, cfg.RequireExisting)
	}
	if err != nil {
		return fmt.Errorf("claim Prometheus S3 journal: %w", err)
	}
	if p.checkpointPrefix != "" {
		frontier := p.journalLease.CheckpointFrontier()
		p.id = frontier.Owner
		p.checkpointRemote = frontier.Checkpoint
		return nil
	}
	_, err = p.restoreJournalArchive(ctx, cfg.RequireExisting)
	return err
}

// Reconcile S3's committed suffix before the local checkpoint and journal
// replay runs. G56 can skip locally retired groups only after verifying its
// checksum-bound marker against the checkpoint during normal recovery.
// Return the end of the contiguous verified stream, including any groups
// newer than the journal sequence in the owner record.
func (p *PrometheusStore) restoreJournalArchive(ctx context.Context, requireExisting bool) (uint64, error) {
	retired, err := p.readJournalRetirement()
	if err != nil {
		return 0, err
	}
	return p.restoreJournalFrom(ctx, requireExisting, retired.through, 0)
}

// A v3 root starts verification at F+1, including the groups already
// represented by surviving checkpoint links through the checkpoint frontier.
func (p *PrometheusStore) restoreJournalFrom(ctx context.Context, requireExisting bool, through, checkpoint uint64) (uint64, error) {
	local, err := promRecoveryFiles(p.journal, "request", false)
	if err != nil {
		return 0, err
	}
	for len(local) != 0 && local[0].sequence <= through {
		local = local[1:]
	}
	strict := p.archive.compactRetained != nil
	var frontier uint64
	if p.checkpointPrefix != "" {
		frontier = p.journalLease.CheckpointFrontier().Journal
	}
	// A checkpointed claim already verified that the owner exists. Its
	// journal can be empty until the first group is acknowledged.
	requireFirstGroup := requireExisting && p.checkpointPrefix == ""
	if through != 0 && p.checkpointPrefix == "" {
		// Make sure a retired root still points at its original stream.
		if _, err := p.journalLease.Read(ctx, promSequence("request", 1)); err != nil {
			return 0, fmt.Errorf("verify retired Prometheus S3 journal stream: %w", err)
		}
	}
	for first := through + 1; first != 0; {
		name := promSequence("request", first)
		frame, err := p.journalLease.Read(ctx, name)
		if errors.Is(err, fs.ErrNotExist) {
			if first <= frontier || !strict && len(local) != 0 || first == 1 && requireFirstGroup {
				return 0, fmt.Errorf("missing archived Prometheus journal group %s", name)
			}
			if err := p.journalLease.CheckTail(ctx, name); err != nil {
				return 0, err
			}
			for _, file := range local {
				if err := prompart.QuarantineCompactCache(file.path); err != nil {
					return 0, err
				}
			}
			return first - 1, nil
		}
		if err != nil {
			return 0, fmt.Errorf("read archived Prometheus journal group %s: %w", name, err)
		}
		records, err := inputlog.ParseRequestSegment(frame, first)
		if err != nil {
			return 0, fmt.Errorf("verify archived Prometheus journal group %s: %w", name, err)
		}
		next := first + uint64(len(records))
		if next <= first || first <= frontier && next-1 > frontier || first <= checkpoint && next-1 > checkpoint {
			return 0, fmt.Errorf("archived Prometheus journal group %s crosses the recorded frontier", name)
		}
		matched := false
		if len(local) != 0 && local[0].sequence == first {
			data, err := os.ReadFile(local[0].path)
			if err != nil {
				return 0, err
			}
			matched = bytes.Equal(data, frame)
			if !matched {
				if !strict {
					return 0, fmt.Errorf("local Prometheus journal differs from S3 at %s", name)
				}
				if err := prompart.QuarantineCompactCache(local[0].path); err != nil {
					return 0, err
				}
			}
			local = local[1:]
		}
		if !matched {
			if err := inputlog.RestoreRequestSegment(filepath.Join(p.journal, name), frame); err != nil {
				return 0, err
			}
		}
		for len(local) != 0 && local[0].sequence < next {
			if !strict {
				return 0, fmt.Errorf("local Prometheus journal overlaps archived group %s", name)
			}
			if err := prompart.QuarantineCompactCache(local[0].path); err != nil {
				return 0, err
			}
			local = local[1:]
		}
		first = next
	}
	return 0, errors.New("Prometheus S3 journal sequence exhausted")
}

var errPromJournalRetry = errors.New("Prometheus S3 journal receipt unavailable")

func (p *PrometheusStore) writePromJournal(first uint64, payloads [][]byte) (v2part.Digest, error) {
	name := promSequence("request", first)
	path := filepath.Join(p.journal, name)
	var pin v2part.Digest
	if p.journalLease == nil {
		return pin, p.writer.Write(path, first, payloads)
	}
	err := p.writer.WriteBefore(path, first, payloads, func(frame []byte) error {
		var start time.Time
		if p.metrics != nil {
			start = time.Now()
		}
		var err error
		if p.checkpointPrefix == "" {
			err = p.journalLease.Commit(context.Background(), name, frame)
		} else {
			pin, err = p.journalLease.CommitCheckpointGroup(context.Background(), name, first, first+uint64(len(payloads))-1, frame)
		}
		if p.metrics != nil {
			p.metrics.ObserveJournalReceipt(start, err)
			p.metrics.FinishObject(prommetrics.Journal, err)
		}
		switch {
		case err == nil:
			return nil
		case errors.Is(err, prompart.ErrIntakeFenced), errors.Is(err, prompart.ErrIntakeJournalConflict):
			return err
		default:
			return errors.Join(errPromJournalRetry, err)
		}
	})
	return pin, err
}
