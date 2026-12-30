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

// The v3 record includes four decimal uint64 values, each up to 20 digits.
const intakeCheckpointOwnerLimit = 544

// IntakeCheckpointFrontier tracks the journal tail and the published
// checkpoint chain. The owner record snapshots the journal tail when it is
// renewed, checkpointed or released. Its recorded journal sequence is a lower
// bound, since later groups can be durable before the next owner update.
type IntakeCheckpointFrontier struct {
	Owner      v2part.PartID
	Journal    uint64
	Checkpoint uint64
	Digest     v2part.Digest
	Increment  IntakeCheckpointIncrement
	Base       IntakeCheckpointBase
}

type intakeCheckpointLease struct {
	mu      sync.Mutex
	binding v2part.Digest
	epoch   v2part.PartID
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
	if _, err := rand.Read(checkpoint.epoch[:]); err != nil {
		return nil, err
	}
	return s.claim(ctx, checkpoint, local, requireExisting)
}

func (c *intakeCheckpointLease) appendOwner(body []byte) []byte {
	if b := c.Base; b.Through != 0 {
		a := c.Increment
		return fmt.Appendf(body, " checkpoint-v3 %x %x %d %d %x %d %x %x %d %x %x",
			c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest, a.Through, a.Digest, a.Epoch,
			b.Through, b.Link, b.Digest)
	}
	if a := c.Increment; a.Through != 0 {
		return fmt.Appendf(body, " checkpoint-v2 %x %x %d %d %x %d %x %x",
			c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest, a.Through, a.Digest, a.Epoch)
	}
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
	v1 := len(fields) == 6 && fields[0] == "checkpoint-v1"
	v2 := len(fields) == 9 && fields[0] == "checkpoint-v2"
	v3 := len(fields) == 12 && fields[0] == "checkpoint-v3"
	if (!v1 && !v2 && !v3) || fields[1] != hex.EncodeToString(c.binding[:]) {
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
	if v2 || v3 {
		a := &f.Increment
		through, err := strconv.ParseUint(fields[6], 10, 64)
		a.Through = through
		n, digestErr := hex.Decode(a.Digest[:], []byte(fields[7]))
		m, epochErr := hex.Decode(a.Epoch[:], []byte(fields[8]))
		if err != nil || digestErr != nil || n != len(a.Digest) || epochErr != nil || m != len(a.Epoch) ||
			(v2 && a.Through == 0) || !a.valid(checkpoint) {
			return "", errors.New("invalid Prometheus S3 incremental checkpoint anchor")
		}
	}
	if v3 {
		b := &f.Base
		through, err := strconv.ParseUint(fields[9], 10, 64)
		b.Through = through
		n, linkErr := hex.Decode(b.Link[:], []byte(fields[10]))
		m, digestErr := hex.Decode(b.Digest[:], []byte(fields[11]))
		if err != nil || linkErr != nil || n != len(b.Link) || digestErr != nil || m != len(b.Digest) ||
			!b.Valid() || through > checkpoint || through == checkpoint && b.Link != f.Digest ||
			f.Increment.Through != 0 && f.Increment.Through <= through {
			return "", errors.New("invalid Prometheus S3 full checkpoint anchor")
		}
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
	actual, err := readIntakeObject(out, intakeCheckpointOwnerLimit)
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

// CommitCheckpointGroup obtains the immutable journal receipt within the
// owner proof window. The next owner update records the verified tail.
func (l *IntakeJournalLease) CommitCheckpointGroup(ctx context.Context, name string, first, last uint64, frame []byte) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Journal || last < first || last == ^uint64(0) {
		return ErrIntakeJournalConflict
	}
	if l.reclaim != nil {
		if l.reclaim.closed {
			return ErrIntakeFenced
		}
		if err := l.reclaim.stock.commitJournal(l.journal.base+name, uint64(len(frame))); err != nil {
			return err
		}
	}
	if err := l.commit(ctx, name, frame); err != nil {
		return err
	}
	c.Journal = last
	return nil
}

// RecoverJournalFrontier adopts the contiguous tail after archive verification
// and replay. The next owner update records it alongside any new groups.
func (l *IntakeJournalLease) RecoverJournalFrontier(ctx context.Context, last uint64) error {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if last < l.checkpoint.Journal {
		return fmt.Errorf("recovered Prometheus sequence %d is behind recorded S3 journal frontier %d", last, l.checkpoint.Journal)
	}
	if err := l.check(ctx); err != nil {
		return err
	}
	l.checkpoint.Journal = last
	return nil
}

// CheckpointEpoch names this ownership claim and stays fixed across lease renewals.
func (l *IntakeJournalLease) CheckpointEpoch() v2part.PartID {
	return l.checkpoint.epoch
}

func (l *IntakeJournalLease) CommitCheckpoint(ctx context.Context, first, last uint64, prior, digest v2part.Digest, increment IntakeCheckpointIncrement) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Checkpoint || last < first || last > c.Journal ||
		prior != c.Digest || digest == (v2part.Digest{}) ||
		increment != (IntakeCheckpointIncrement{}) && (!increment.valid(last) ||
			increment.Through != last || increment.Epoch != c.epoch) {
		return errors.New("noncontiguous Prometheus S3 intake checkpoint")
	}
	return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Checkpoint, c.Digest = last, digest
		if increment.Through != 0 {
			c.Increment = increment
		}
	})
}

// CommitCheckpointBase replaces the recovery prefix at the currently committed
// seal. The expected checkpoint fences preparers while the current journal
// tail (which can advance during preparation) supplies the new owner record.
func (l *IntakeJournalLease) CommitCheckpointBase(ctx context.Context, expected IntakeCheckpointFrontier, base IntakeCheckpointBase) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Owner != expected.Owner || c.Checkpoint != expected.Checkpoint || c.Digest != expected.Digest ||
		c.Increment != expected.Increment || c.Base != expected.Base || !base.Valid() ||
		base.Through <= c.Base.Through || base.Through != c.Checkpoint ||
		base.Link != c.Digest || c.Checkpoint > c.Journal {
		return ErrIntakeJournalConflict
	}
	return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Base = base
		c.Increment = IntakeCheckpointIncrement{}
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
