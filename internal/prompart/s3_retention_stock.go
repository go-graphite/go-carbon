package prompart

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ErrIntakeStockCredit leaves the next group retryable through the normal
// journal receipt path. A reservation is retained after an uncertain PUT.
var ErrIntakeStockCredit = errors.New("Prometheus S3 owner has insufficient stock credit")

type IntakeStockBudget struct {
	Bytes            uint64 `toml:"bytes"`
	Keys             uint64 `toml:"keys"`
	PublicationBytes uint64 `toml:"publication-bytes"`
	PublicationKeys  uint64 `toml:"publication-keys"`
	ReclamationBytes uint64 `toml:"reclamation-bytes"`
	ReclamationKeys  uint64 `toml:"reclamation-keys"`
}

func (b IntakeStockBudget) Validate() error {
	if b.ReclamationKeys < 3 || b.Keys <= b.ReclamationKeys ||
		b.PublicationKeys == 0 || b.Keys-b.ReclamationKeys <= b.PublicationKeys ||
		b.ReclamationBytes < retentionCursorLimit+retentionMarkLimit || b.Bytes <= b.ReclamationBytes ||
		b.PublicationBytes == 0 || b.Bytes-b.ReclamationBytes <= b.PublicationBytes {
		return errors.New("S3 stock limits must leave positive journal credit after publication and reclamation reserves")
	}
	return nil
}

type stockUse uint8

const (
	stockJournal stockUse = iota
	stockPublication
	stockReclamation
)

type intakeStock struct {
	mu       sync.Mutex
	budget   IntakeStockBudget
	keys     map[string]uint64
	bytes    uint64
	prepared string // Only the serialized intake group may have a tentative key.
}

func (s *intakeStock) reserve(key string, size uint64, use stockUse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reserveLocked(key, size, use)
}

func (s *intakeStock) reserveLocked(key string, size uint64, use stockUse) error {
	old, exists := s.keys[key]
	if exists && size <= old {
		return nil
	}
	bytes, keys := s.budget.Bytes, s.budget.Keys
	if use != stockReclamation {
		bytes -= s.budget.ReclamationBytes
		keys -= s.budget.ReclamationKeys
	}
	if use == stockJournal {
		bytes -= s.budget.PublicationBytes
		keys -= s.budget.PublicationKeys
	}
	if (!exists && uint64(len(s.keys)) >= keys) || s.bytes > bytes || size-old > bytes-s.bytes {
		return ErrIntakeStockCredit
	}
	s.add(key, size)
	return nil
}

// ReserveJournalGroup checks credit before admission can mutate series state.
// The upper bound is converted to the exact frame charge before its first PUT.
func (r *IntakeReclaimer) ReserveJournalGroup(first, size uint64) error {
	key := fmt.Sprintf("%srequest-%020d", r.scope.journal, first)
	s := &r.stock
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prepared != "" {
		return ErrIntakeJournalConflict
	}
	if _, exists := s.keys[key]; exists {
		return ErrIntakeJournalConflict
	}
	if err := s.reserveLocked(key, size, stockJournal); err != nil {
		return err
	}
	s.prepared = key
	return nil
}

func (r *IntakeReclaimer) ReleaseUnusedJournalCredit() {
	s := &r.stock
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prepared != "" {
		s.bytes -= s.keys[s.prepared]
		delete(s.keys, s.prepared)
		s.prepared = ""
	}
}

func (s *intakeStock) commitJournal(key string, size uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.reserveLocked(key, size, stockJournal); err != nil {
		return err
	}
	if s.prepared == key {
		s.bytes -= s.keys[key] - size
		s.keys[key], s.prepared = size, ""
	}
	return nil
}

func (r *IntakeReclaimer) reservePlan(key string, size uint64, use stockUse) error {
	return r.stock.reservePlan(key, size, uint64(r.markLimit()), use)
}

func (s *intakeStock) reservePlan(key string, size, markBytes uint64, use stockUse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	type reservation struct {
		key  string
		size uint64
	}
	objects := [...]reservation{{key + "/cursor", retentionCursorLimit}, {key + "/mark", markBytes}, {key, size}}
	var added [len(objects)]string
	for i, obj := range objects {
		_, exists := s.keys[obj.key]
		if err := s.reserveLocked(obj.key, obj.size, use); err != nil {
			for _, addedKey := range added[:i] {
				if addedKey != "" {
					s.bytes -= s.keys[addedKey]
					delete(s.keys, addedKey)
				}
			}
			return err
		}
		if !exists {
			added[i] = obj.key
		}
	}
	return nil
}

// add runs under mu or while the stock is still private to the opener.
func (s *intakeStock) add(key string, size uint64) {
	if old := s.keys[key]; size >= old {
		s.bytes += size - old
		s.keys[key] = size
	}
}

func (s *intakeStock) release(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bytes -= s.keys[key]
	delete(s.keys, key)
}

func (r *IntakeReclaimer) loadStock(ctx context.Context) error {
	prefixes := append([]string{r.scope.journal}, r.publicationPrefixes...)
	for _, prefix := range prefixes {
		if err := r.loadStockPrefix(ctx, prefix); err != nil {
			return err
		}
	}
	r.stock.add(r.scope.journal+"owner", intakeCheckpointOwnerLimit)
	return nil
}

func (r *IntakeReclaimer) loadStockPrefix(ctx context.Context, prefix string) error {
	return r.list(ctx, prefix, "", func(obj types.Object) (bool, error) {
		key, size := aws.ToString(obj.Key), aws.ToInt64(obj.Size)
		if obj.Size == nil || size < 0 {
			return false, fmt.Errorf("S3 stock listing lacks size for %q", key)
		}
		if uint64(size)+retentionCursorLimit+retentionMarkLimit+intakeCheckpointOwnerLimit > math.MaxUint64-r.stock.bytes {
			return false, errors.New("S3 retention stock size overflow")
		}
		r.stock.add(key, uint64(size))
		// A draft reserves its future receipt and cursor before activation.
		if strings.HasPrefix(key, r.planPrefix) && validRetentionDigest(strings.TrimPrefix(key, r.planPrefix)) {
			r.stock.add(key+"/cursor", retentionCursorLimit)
			r.stock.add(key+"/mark", uint64(r.markLimit()))
		}
		if (r.expiryCatalog != "" || r.compact != nil) && (uint64(len(r.stock.keys)) > r.stock.budget.Keys || r.stock.bytes > r.stock.budget.Bytes) {
			return false, ErrIntakeStockCredit
		}
		return true, nil
	})
}

// Inventory must follow the preceding claim's last possible PUT. In
// particular, a lost response must have had time to become visible before a
// cold owner decides that a reservation returned to stock.
func (r *IntakeReclaimer) settlePredecessor(ctx context.Context) error {
	previous := r.lease.previous
	if !previous.exists {
		return nil
	}
	if previous.modified.IsZero() {
		return errors.New("S3 retention requires the previous owner's modification time")
	}
	grace := r.timeout + time.Second
	if !previous.released {
		grace += intakeLeaseSafe
	}
	safe := previous.modified.Add(grace)
	ctx, cancel := context.WithTimeout(ctx, grace+r.lease.journal.timeout)
	defer cancel()
	for {
		now, _, err := r.observeOwner(ctx)
		if err != nil {
			return err
		}
		if !now.Before(safe) {
			return nil
		}
		timer := time.NewTimer(min(safe.Sub(now), intakeLeaseRefresh/2))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (r *IntakeReclaimer) list(ctx context.Context, prefix, after string, visit func(types.Object) (bool, error)) error {
	j := r.lease.journal
	for {
		if err := r.lease.Check(ctx); err != nil {
			return err
		}
		call, cancel := context.WithTimeout(ctx, j.timeout)
		in := &s3.ListObjectsV2Input{Bucket: &j.bucket, Prefix: &prefix, MaxKeys: aws.Int32(1000)}
		if after != "" {
			in.StartAfter = &after
		}
		out, err := j.client.ListObjectsV2(call, in)
		cancel()
		if err != nil {
			return err
		}
		for _, obj := range out.Contents {
			key := aws.ToString(obj.Key)
			if key <= after || !strings.HasPrefix(key, prefix) {
				return errors.New("out-of-order or foreign key in S3 retention listing")
			}
			after = key
			more, err := visit(obj)
			if err != nil || !more {
				return err
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			return nil
		}
		if len(out.Contents) == 0 {
			return errors.New("empty truncated S3 retention listing")
		}
	}
}
