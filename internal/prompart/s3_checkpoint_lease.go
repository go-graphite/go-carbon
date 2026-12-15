package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// IntakeCheckpointFrontier is persisted in the journal's conditional owner
// record. A missing final journal group is therefore distinguishable from EOF.
type IntakeCheckpointFrontier struct {
	Owner      v2part.PartID
	Journal    uint64
	Checkpoint uint64
	Digest     v2part.Digest
}

type intakeCheckpointLease struct {
	mu      sync.Mutex
	binding v2part.Digest
	IntakeCheckpointFrontier
}

func (s *IntakeJournal) ClaimCheckpoint(ctx context.Context, binding v2part.Digest, owner v2part.PartID, requireExisting bool) (*IntakeJournalLease, error) {
	local := owner != (v2part.PartID{})
	if !local {
		if _, err := rand.Read(owner[:]); err != nil {
			return nil, err
		}
	}
	checkpoint := &intakeCheckpointLease{binding: binding, IntakeCheckpointFrontier: IntakeCheckpointFrontier{Owner: owner}}
	return s.claim(ctx, checkpoint, local, requireExisting)
}

func (c *intakeCheckpointLease) appendOwner(body []byte) []byte {
	return fmt.Appendf(body, " checkpoint-v1 %x %x %d %d %x", c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest)
}

func parseIntakeCheckpointOwner(token string, c *intakeCheckpointLease, local bool) (string, error) {
	token, record, versioned := strings.Cut(token, " ")
	if !versioned {
		if c != nil && !local {
			return "", errors.New("initial Prometheus S3 checkpoint activation requires the existing owner's cache")
		}
		return token, nil
	}
	fields := strings.Split(record, " ")
	if c == nil {
		return "", errors.New("Prometheus S3 journal requires its bound intake checkpoint")
	}
	if len(fields) != 6 || fields[0] != "checkpoint-v1" || fields[1] != hex.EncodeToString(c.binding[:]) {
		return "", errors.New("invalid or mismatched Prometheus S3 intake checkpoint binding")
	}
	var f IntakeCheckpointFrontier
	n, ownerErr := hex.Decode(f.Owner[:], []byte(fields[2]))
	journal, journalErr := strconv.ParseUint(fields[3], 10, 64)
	checkpoint, checkpointErr := strconv.ParseUint(fields[4], 10, 64)
	m, digestErr := hex.Decode(f.Digest[:], []byte(fields[5]))
	if ownerErr != nil || n != len(f.Owner) || f.Owner == (v2part.PartID{}) ||
		local && f.Owner != c.Owner || journalErr != nil || checkpointErr != nil ||
		checkpoint > journal || digestErr != nil || m != len(f.Digest) ||
		(checkpoint == 0) != (f.Digest == (v2part.Digest{})) {
		return "", errors.New("invalid Prometheus S3 intake checkpoint frontier or owner ID")
	}
	f.Journal, f.Checkpoint = journal, checkpoint
	c.IntakeCheckpointFrontier = f
	return token, nil
}

func (l *IntakeJournalLease) confirmOwnerUpdate(ctx context.Context, body []byte, putErr error) (string, error) {
	out, err := l.journal.get(ctx, "owner")
	if err != nil {
		return "", errors.Join(putErr, err)
	}
	actual, err := readIntakeObject(out, 384)
	if err != nil {
		return "", errors.Join(putErr, err)
	}
	if etag := aws.ToString(out.ETag); bytes.Equal(body, actual) && etag != "" {
		return etag, nil
	}
	return "", putErr
}

func (l *IntakeJournalLease) CheckpointFrontier() IntakeCheckpointFrontier {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	return l.checkpoint.IntakeCheckpointFrontier
}

// CommitCheckpointGroup has the ordinary immutable journal receipt plus a
// fenced remote high-water mark. A crash between them leaves a replayable
// unacknowledged group. An ACK is possible only after both writes.
func (l *IntakeJournalLease) CommitCheckpointGroup(ctx context.Context, name string, first, last uint64, frame []byte) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Journal || last < first || last == ^uint64(0) {
		return ErrIntakeJournalConflict
	}
	if err := l.commit(ctx, name, frame); err != nil {
		return err
	}
	return l.advanceJournal(ctx, last)
}

// RecoverJournalFrontier adopts a fully verified group that made it to S3
// before its owner could record the frontier or acknowledge the client.
func (l *IntakeJournalLease) RecoverJournalFrontier(ctx context.Context, last uint64) error {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if last <= l.checkpoint.Journal {
		return nil
	}
	return l.advanceJournal(ctx, last)
}

func (l *IntakeJournalLease) advanceJournal(ctx context.Context, last uint64) error {
	return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Journal = last
	})
}

func (l *IntakeJournalLease) CommitCheckpoint(ctx context.Context, first, last uint64, prior, digest v2part.Digest) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Checkpoint || last < first || last > c.Journal ||
		prior != c.Digest || digest == (v2part.Digest{}) {
		return errors.New("noncontiguous Prometheus S3 intake checkpoint")
	}
	return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Checkpoint, c.Digest = last, digest
	})
}

func (l *IntakeJournalLease) advanceCheckpointOwner(ctx context.Context, advance func(*intakeCheckpointLease)) error {
	if l.elapsed() >= intakeLeaseSafe {
		return ErrIntakeFenced
	}
	ctx, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	defer cancel()
	old := l.checkpoint.IntakeCheckpointFrontier
	advance(l.checkpoint)
	if err := l.update(ctx, "active"); err != nil {
		l.checkpoint.IntakeCheckpointFrontier = old
		if intakePrecondition(err) {
			return errors.Join(ErrIntakeFenced, err)
		}
		return err
	}
	return nil
}

// SealCommitContext fences the final G60 visibility PUT. Large immutable
// payloads can upload without holding the lease lock or delaying intake.
func (l *IntakeJournalLease) SealCommitContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if err := l.check(ctx); err != nil {
		return nil, nil, err
	}
	call, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	return call, cancel, nil
}
