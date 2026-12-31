package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"math"
	"slices"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type compactClosureAuditKey struct{}
type compactCoverageReadsKey struct{}

type compactOrdinalInterval struct {
	after, through uint64
}

func (r compactOrdinalInterval) intersects(first, last uint64) bool {
	return r.after < r.through && r.after < last && first <= r.through
}

type compactClosureAudit struct {
	intervals          [2]compactOrdinalInterval
	primary, authority compactCoverageAuthority
}

func (a compactClosureAudit) intersects(first, last uint64) bool {
	return a.intervals[0].intersects(first, last) || a.intervals[1].intersects(first, last)
}

func (a compactClosureAudit) hasGap(o catalogOwner) bool {
	return a.intersects(o.LooseAfter+1, math.MaxUint64) ||
		slices.ContainsFunc(o.Omitted, func(o compactOmission) bool { return a.intersects(o.First, o.Last) })
}

type compactCoverageAuthority struct {
	Root, ETag, Floor string
	HoldSerial        uint64
	Holds             v2part.Digest
}

func compactCoverageScope(c committedCatalog, receipt catalogStateReceipt) compactCoverageAuthority {
	holds := receipt.state.Holds
	if len(holds) == 0 {
		holds = nil
	}
	raw, err := json.Marshal(holds)
	if err != nil || c.etag == "" || receipt.state.Compact == nil {
		return compactCoverageAuthority{}
	}
	return compactCoverageAuthority{c.pointer.Root, c.etag, receipt.state.Floor.Root,
		receipt.state.Compact.HoldSerial, sha256.Sum256(raw)}
}

func bindCompactCoverage(ctx context.Context, c committedCatalog, receipt catalogStateReceipt, mirror bool) (context.Context, error) {
	audit, ok := ctx.Value(compactClosureAuditKey{}).(compactClosureAudit)
	if !ok || audit.primary == (compactCoverageAuthority{}) {
		return ctx, nil
	}
	audit.authority = compactCoverageScope(c, receipt)
	if !mirror && audit.authority != audit.primary {
		return ctx, ErrS3CatalogCoverage
	}
	// The recovery verifier still opens the live loose tail. A lagging
	// mirror can prove only its committed ranges, and the loose-delete
	// fence independently requires both roots to cover the candidate.
	through := c.root.Owners[0].LooseAfter
	audit.intervals[0].through = min(audit.intervals[0].through, through)
	if mirror {
		audit.intervals[1].through = min(audit.intervals[1].through, through)
	}
	return context.WithValue(ctx, compactClosureAuditKey{}, audit), nil
}

// These ETags came from the same GETs whose entire bodies matched the
// manifest and descriptor pins. An ordinary closure receipt cannot supply
// destructive coverage, even when it records a previously parsed archive.
type compactArchiveCoverage struct {
	Authority compactCoverageAuthority
	ETags     []string
	MaxMS     int64
}

func (a verifiedCompactArchive) validCoverage() bool {
	p := a.Coverage
	return a.Bodies && validRetentionDigest(p.Authority.Root) && p.Authority.ETag != "" &&
		validRetentionDigest(p.Authority.Floor) && p.Authority.Holds != (v2part.Digest{}) &&
		len(a.Objects) > 1 && len(p.ETags) == len(a.Objects) &&
		!slices.ContainsFunc(p.ETags, func(tag string) bool { return tag == "" || len(tag) > 256 })
}

func (s *s3ReadSource) proveCompactArchive(ctx context.Context, prefix, owner string, g catalogGeneration,
	authority compactCoverageAuthority, prior verifiedCompactArchive,
) (verifiedCompactArchive, error) {
	shard := catalogShard(prefix, owner, g)
	// Custom endpoints can return unchanged metadata for a replaced body.
	if !s.supportsCompactContentETags() {
		authority = compactCoverageAuthority{}
	}
	if prior.Coverage != nil && prior.Coverage.Authority == authority &&
		s.checkCompactCoverage(ctx, shard, prior, nil) {
		return prior, nil
	}
	if authority != (compactCoverageAuthority{}) {
		ctx = context.WithValue(ctx, compactCoverageReadsKey{}, &sync.Map{})
	}
	a, err := s.readCompactArchive(ctx, prefix, owner, g, floatVerifyBodies)
	a.inheritContentETags(prior)
	if a.Coverage != nil {
		a.Coverage.Authority = authority
		if !a.validCoverage() {
			a.Coverage = nil
		}
	}
	return a, err
}

func (s *s3ReadSource) checkCompactCoverage(ctx context.Context, shard string, a verifiedCompactArchive, refs []intakeDeleteKey) bool {
	check := func(ctx context.Context, i int) error {
		o := a.Objects[i]
		key := a.key(shard, i)
		head, err := s.headObjectChecksum(ctx, key)
		if err != nil {
			return err
		}
		if head == nil || aws.ToString(head.ETag) != a.Coverage.ETags[i] ||
			head.ContentLength == nil || *head.ContentLength != o.Size {
			return errCompactProofIdentity
		}
		if digest, ok := fullObjectSHA256(head); !ok || digest != o.Pin {
			return errCompactProofIdentity
		}
		if refs != nil {
			refs[i] = intakeDeleteKey{Key: key, ETag: *head.ETag, Bytes: uint64(o.Size), SHA256: &o.Pin}
		}
		return nil
	}
	// Use the manifest to establish that this endpoint supplies the required
	// metadata before issuing checks for all parts of the generation.
	return s.supportsCompactContentETags() && check(ctx, 0) == nil &&
		openParts(ctx, len(a.Objects)-1, cap(s.slots), func(ctx context.Context, i int) error { return check(ctx, i+1) }) == nil
}

func (r *IntakeReclaimer) captureProvedExpiryGeneration(ctx context.Context, prior *compactClosureReceipt,
	c committedCatalog, receipt catalogStateReceipt, g catalogGeneration, mirror bool,
) (CatalogExpiryGeneration, error) {
	m := r.managedExpiry
	s, prefix := m.publisher.catalogReadback(), m.prefix
	if mirror {
		s, prefix = m.destination, m.copyPrefix
	}
	owner := c.root.Owners[0].Owner
	// An authenticated successor can preserve the exact generation across
	// appends and omissions. Check the current hold set and live identities
	// before translating its coverage into a conditional expiry plan.
	if prior != nil && prior.Binding == m.binding && prior.Mirror == mirror && c.root.follows(prior.Catalog) {
		authority := compactCoverageScope(c, receipt)
		if a, ok := compactClosureArchive(prior, g); ok && a.Coverage != nil &&
			a.Coverage.Authority.Holds == authority.Holds && a.Coverage.Authority.HoldSerial == authority.HoldSerial &&
			len(a.Objects) <= catalogExpiryPlanKeys {
			item := CatalogExpiryGeneration{
				catalogExpiryIdentity: catalogExpiryIdentity{First: g.First, Last: g.Last, Manifest: g.Manifest, MaxMS: a.Coverage.MaxMS},
				keys:                  make([]intakeDeleteKey, len(a.Objects)),
			}
			if s.checkCompactCoverage(ctx, catalogShard(prefix, owner, g), a, item.keys) {
				for _, ref := range item.keys {
					if ref.Bytes > math.MaxUint64-item.Bytes {
						return CatalogExpiryGeneration{}, ErrS3Corrupt
					}
					item.Bytes += ref.Bytes
				}
				return item, nil
			}
		}
	}
	return s.captureExpiryGeneration(ctx, prefix, owner, g, r)
}
