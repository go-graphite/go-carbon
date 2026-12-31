package prompart

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
)

// S3RetentionMode controls remote retention observation and catalog expiry.
type S3RetentionMode string

const (
	S3RetentionOff     S3RetentionMode = "off"
	S3RetentionObserve S3RetentionMode = "observe"
	S3RetentionReclaim S3RetentionMode = "reclaim"
)

func (m S3RetentionMode) Enabled() bool { return m == S3RetentionObserve || m == S3RetentionReclaim }

func (m S3RetentionMode) Validate(checkpointPrefix string) error {
	switch m {
	case "", S3RetentionOff:
		return nil
	case S3RetentionObserve, S3RetentionReclaim:
		if checkpointPrefix == "" {
			return fmt.Errorf("remote-retention %s requires intake-checkpoint-prefix", m)
		}
		return nil
	default:
		return fmt.Errorf("invalid remote-retention mode %q (want off, observe or reclaim)", m)
	}
}

func ValidateCatalogExpiry(mode S3RetentionMode, prefix string, window time.Duration) error {
	if window < 0 || window != 0 && (!mode.Enabled() || prefix == "") {
		return errors.New("remote-retention retention-window requires a managed catalog in observe or reclaim mode")
	}
	if mode == S3RetentionReclaim && prefix == "" {
		return errors.New("remote-retention reclaim requires a catalog-prefix")
	}
	return nil
}

type s3RetentionKind uint8

const (
	retentionUnknown s3RetentionKind = iota
	retentionJournal
	retentionOwner
	retentionCheckpoint
	retentionSlot
	retentionManifest
	retentionDescriptor
	retentionData
	retentionIndex
	retentionMembership
	retentionLate
	retentionImport
	retentionKindCount
)

var retentionKindNames = [retentionKindCount]string{
	retentionJournal: "journal", retentionOwner: "owner", retentionCheckpoint: "checkpoint",
	retentionSlot: "seal_slot", retentionManifest: "manifest", retentionDescriptor: "descriptor",
	retentionData: "data", retentionIndex: "index", retentionMembership: "membership",
	retentionLate: "late", retentionImport: "import",
}

type s3RetentionRelease uint8

const (
	retentionRebased s3RetentionRelease = iota + 1
	retentionReplaced
	retentionExpired
	retentionAttemptClosed
)

// A retirement proof is assembled by the verifier of the committed full base
// and catalog. held contains the union of all surviving dependencies, including
// static and draining readers, rollback roots and unfinished copies. retired
// contains exact keys with verified evidence for their release. A LIST result
// by itself cannot populate either set.
type s3RetentionProof struct {
	owner                          v2part.PartID
	journalBase, checkpoint, seals string
	baseThrough, catalogThrough    uint64
	serverTime                     time.Time
	objectTimeout, grace           time.Duration
	held                           map[string]struct{}
	retired                        []s3RetentionObject
}

type s3RetentionObject struct {
	key        string
	bytes      uint64
	groupLast  uint64 // Verified from the journal receipt, whose key names its first ordinal.
	releasedAt time.Time
	release    s3RetentionRelease
}

type S3RetentionCandidate struct {
	Key, Reason string
	Bytes       uint64
	kind        s3RetentionKind
}

func (c S3RetentionCandidate) Kind() string { return retentionKindNames[c.kind] }

type S3RetentionPlan struct {
	Journal, Checkpoint, Base, Catalog uint64
	Candidates                         []S3RetentionCandidate
}

// PlanRetention observes the lease's in-memory verified journal tail, including
// receipts newer than the last owner record, and its committed checkpoint.
// Report the full base pinned by the owner. Retirement still requires a
// verified catalog and exact evidence for each released key.
func (l *IntakeJournalLease) PlanRetention() (S3RetentionPlan, error) {
	return planS3Retention(l.CheckpointFrontier(), nil)
}

func planS3Retention(frontier IntakeCheckpointFrontier, proof *s3RetentionProof) (S3RetentionPlan, error) {
	if frontier.Checkpoint > frontier.Journal {
		return S3RetentionPlan{}, errors.New("invalid S3 retention checkpoint frontier")
	}
	plan := S3RetentionPlan{Journal: frontier.Journal, Checkpoint: frontier.Checkpoint, Base: frontier.Base.Through}
	if proof == nil {
		return plan, nil
	}
	if frontier.Owner == (v2part.PartID{}) || proof.owner != frontier.Owner ||
		proof.baseThrough > plan.Checkpoint || proof.catalogThrough > proof.baseThrough ||
		proof.held == nil || proof.serverTime.IsZero() || proof.objectTimeout <= 0 ||
		proof.grace < intakeRetentionMinimumGrace || proof.grace-intakeRetentionMinimumGrace < proof.objectTimeout ||
		!validBlockUploadsPrefix(proof.checkpoint) || !validBlockUploadsPrefix(proof.seals) ||
		!validRetentionJournalBase(proof.journalBase) {
		return S3RetentionPlan{}, errors.New("invalid S3 retention proof")
	}
	plan.Base, plan.Catalog = proof.baseThrough, proof.catalogThrough
	scope := newS3RetentionScope(proof)
	deadline := proof.serverTime.Add(-proof.grace)
	seen := make(map[string]s3RetentionObject)
	for _, obj := range proof.retired {
		if previous, ok := seen[obj.key]; ok {
			if previous != obj {
				return S3RetentionPlan{}, fmt.Errorf("conflicting S3 retirement evidence for %q", obj.key)
			}
			continue
		}
		seen[obj.key] = obj
		if _, held := proof.held[obj.key]; held || obj.releasedAt.IsZero() || obj.releasedAt.After(deadline) {
			continue
		}
		kind, ordinal := scope.classify(obj.key)
		if reason := plan.retentionReason(obj, kind, ordinal); reason != "" {
			plan.Candidates = append(plan.Candidates, S3RetentionCandidate{
				Key: obj.key, Reason: reason, Bytes: obj.bytes, kind: kind,
			})
		}
	}
	slices.SortFunc(plan.Candidates, func(a, b S3RetentionCandidate) int { return strings.Compare(a.Key, b.Key) })
	return plan, nil
}

func (p S3RetentionPlan) retentionReason(obj s3RetentionObject, kind s3RetentionKind, ordinal uint64) string {
	switch kind {
	case retentionJournal:
		if obj.release == retentionRebased && ordinal <= obj.groupLast && obj.groupLast <= p.Base {
			return "journal group covered by full base"
		}
	case retentionCheckpoint:
		if obj.release == retentionRebased && ordinal <= p.Base {
			return "checkpoint link cut by full base"
		}
		if obj.release == retentionAttemptClosed {
			return "checkpoint attempt fenced and closed"
		}
	case retentionSlot, retentionManifest, retentionDescriptor, retentionData, retentionIndex, retentionMembership, retentionLate:
		if obj.release == retentionAttemptClosed && kind != retentionSlot {
			return "publication attempt fenced and closed"
		}
		if ordinal <= p.Catalog {
			switch obj.release {
			case retentionReplaced:
				return "seal covered by full base and replacement catalog"
			case retentionExpired:
				return "seal covered by full base and catalog expiry"
			}
		}
	}
	return ""
}

type s3RetentionScope struct {
	journal, checkpointV1, checkpointV2, seals string
}

func validRetentionJournalBase(base string) bool {
	prefix, found := strings.CutPrefix(base, "prom-journal-v1/")
	return found && strings.HasSuffix(prefix, "/") && validBlockUploadsPrefix(strings.TrimSuffix(prefix, "/"))
}

func newS3RetentionScope(proof *s3RetentionProof) s3RetentionScope {
	owner := hex.EncodeToString(proof.owner[:]) + "/"
	return s3RetentionScope{
		journal:      proof.journalBase,
		checkpointV1: "prom-intake-checkpoint-v1/" + proof.checkpoint + "/" + owner,
		checkpointV2: "prom-intake-checkpoint-v2/" + proof.checkpoint + "/" + owner,
		seals:        sealCommitRoot + proof.seals + "/" + owner,
	}
}

func (s s3RetentionScope) classify(key string) (s3RetentionKind, uint64) {
	if key == s.journal+"owner" {
		return retentionOwner, 0
	}
	if ordinal := retentionOrdinal(key, s.journal+"request-"); ordinal != 0 {
		return retentionJournal, ordinal
	}
	for _, prefix := range [...]string{s.checkpointV1, s.checkpointV2} {
		suffix, found := strings.CutPrefix(key, prefix)
		sequence, pin, split := strings.Cut(suffix, "/")
		if found && split && validRetentionDigest(pin) {
			if ordinal := retentionOrdinal(sequence, ""); ordinal != 0 {
				return retentionCheckpoint, ordinal
			}
		}
	}
	if ordinal := retentionOrdinal(key, s.seals); ordinal != 0 {
		return retentionSlot, ordinal
	}
	raw, found := strings.CutPrefix(key, "prom-pub-v1/")
	slot, payload, split := strings.Cut(raw, "/")
	if !found || !split {
		return retentionUnknown, 0
	}
	decoded, err := hex.DecodeString(slot)
	kind, pin, split := strings.Cut(payload, "/")
	if err != nil || !split || !validRetentionDigest(pin) {
		return retentionUnknown, 0
	}
	if strings.HasPrefix(string(decoded), blockCommitRoot) {
		return retentionImport, 0
	}
	ordinal := retentionOrdinal(string(decoded), s.seals)
	if ordinal == 0 {
		return retentionUnknown, 0
	}
	for k := retentionManifest; k <= retentionLate; k++ {
		if retentionKindNames[k] == kind {
			return k, ordinal
		}
	}
	return retentionUnknown, 0
}

func retentionOrdinal(key, prefix string) uint64 {
	raw, found := strings.CutPrefix(key, prefix)
	if !found || len(raw) != 20 || strings.Trim(raw, "0123456789") != "" {
		return 0
	}
	ordinal, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || ordinal == ^uint64(0) {
		return 0
	}
	return ordinal
}

func validRetentionDigest(raw string) bool {
	return len(raw) == 64 && strings.Trim(raw, "0123456789abcdef") == ""
}

func (p S3RetentionPlan) RecordMetrics(m *prommetrics.Retention) {
	if m == nil {
		return
	}
	var counts, sizes [retentionKindCount]uint64
	for _, c := range p.Candidates {
		counts[c.kind]++
		sizes[c.kind] += c.Bytes
	}
	m.SetFrontiers(p.Journal, p.Checkpoint, p.Base, p.Catalog)
	for kind := retentionJournal; kind < retentionKindCount; kind++ {
		m.SetCandidates(retentionKindNames[kind], counts[kind], sizes[kind])
	}
}
