package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// IntakeCatalogAnchor binds the verified catalog in the same CAS as the
// full recovery base. Through is the catalog's inclusive owner boundary.
type IntakeCatalogAnchor struct {
	Scope   v2part.Digest
	Root    v2part.Digest
	Through uint64
}

func (a IntakeCatalogAnchor) valid(through uint64) bool {
	return a.Scope != (v2part.Digest{}) && a.Root != (v2part.Digest{}) &&
		a.Through != 0 && a.Through != ^uint64(0) && a.Through >= through
}

func catalogScope(prefix, seals string) v2part.Digest {
	return sha256.Sum256([]byte(prefix + "/" + seals))
}

type committedCatalog struct {
	pointer catalogPointer
	root    queryCatalog
	etag    string
}

func (s *s3ReadSource) committedCatalog(ctx context.Context, prefix, seals string) (committedCatalog, error) {
	return s.committedCatalogMode(ctx, prefix, seals, false)
}

func (s *s3ReadSource) committedCatalogMode(ctx context.Context, prefix, seals string, compact bool) (committedCatalog, error) {
	pointer, etag, _, err := readCatalogPointer(ctx, s, prefix)
	if err != nil {
		return committedCatalog{}, err
	}
	root, err := s.readCatalog(ctx, prefix, pointer)
	if err != nil {
		return committedCatalog{}, err
	}
	if root.Seals != seals || root.CompactOnly != compact {
		return committedCatalog{}, fmt.Errorf("%w: catalog has a different seal scope or publication mode", ErrS3Corrupt)
	}
	return committedCatalog{pointer: pointer, root: root, etag: etag}, nil
}

func (c committedCatalog) anchor(prefix string, owner v2part.PartID) IntakeCatalogAnchor {
	i, found := c.root.owner(hex.EncodeToString(owner[:]))
	if !found {
		return IntakeCatalogAnchor{}
	}
	pin, _ := catalogDigest(c.pointer.Root)
	return IntakeCatalogAnchor{Scope: catalogScope(prefix, c.root.Seals), Root: pin, Through: c.root.Owners[i].LooseAfter}
}

func (s *s3ReadSource) catalogStillCurrent(ctx context.Context, prefix string, c committedCatalog) error {
	pointer, etag, _, err := readCatalogPointer(ctx, s, prefix)
	if err != nil {
		return err
	}
	if etag != c.etag || pointer.Root != c.pointer.Root || !slices.Equal(pointer.Floors, c.pointer.Floors) {
		return fmt.Errorf("%w: catalog changed during verification", ErrS3Incomplete)
	}
	return nil
}

// Read the exact owner anchor and prove the current root preserves it. A
// superseded root remains a recovery dependency until the next owner rebase.
func (s *s3ReadSource) verifyCatalogAnchor(ctx context.Context, prefix string, c committedCatalog, owner v2part.PartID, anchor IntakeCatalogAnchor) error {
	current := c.anchor(prefix, owner)
	if current.Scope != anchor.Scope || current.Through < anchor.Through {
		return fmt.Errorf("%w: catalog is behind the owner checkpoint floor", ErrS3Incomplete)
	}
	if current == anchor {
		return nil
	}
	pin := hex.EncodeToString(anchor.Root[:])
	prior, err := s.readCatalogRoot(ctx, prefix, pin)
	if err != nil {
		return err
	}
	name := hex.EncodeToString(owner[:])
	i, found := prior.owner(name)
	if !found || prior.Owners[i].LooseAfter != anchor.Through || !c.root.follows(prior) {
		return fmt.Errorf("%w: catalog regressed from the owner checkpoint root", ErrS3Incomplete)
	}
	j, _ := c.root.owner(name)
	for _, g := range prior.Owners[i].Generations {
		next, retained := c.root.Owners[j].generation(g.Last)
		if retained && g.Recovery != "" && next.Recovery != g.Recovery {
			return fmt.Errorf("%w: catalog changed a pinned seal recovery generation", ErrS3CatalogCoverage)
		}
	}
	return nil
}

// Verify the query closure through the committed boundary using a source
// with no local cache or reused reader mounts.
func (s *s3ReadSource) verifyCatalogClosure(ctx context.Context, prefix string, c committedCatalog, owner v2part.PartID, held map[string]struct{}) error {
	return s.verifyCatalogClosureAfter(ctx, prefix, c, owner, held, 0, floatVerifyBodies)
}

func (s *s3ReadSource) verifyCatalogClosureAfter(ctx context.Context, prefix string, c committedCatalog, owner v2part.PartID, held map[string]struct{}, after uint64, verification floatPublicationVerification) error {
	name := hex.EncodeToString(owner[:])
	i, found := c.root.owner(name)
	if !found {
		return fmt.Errorf("%w: catalog has no coverage for the intake owner", ErrS3Incomplete)
	}
	if held != nil {
		held[catalogRoot+prefix+"/root/"+c.pointer.Root] = struct{}{}
	}
	for _, g := range c.root.Owners[i].Generations {
		if g.Last <= after {
			continue
		}
		blocks, err := s.openCatalogGenerationVerified(ctx, prefix, name, g, verification)
		if err != nil {
			return err
		}
		if held != nil {
			shard := catalogShard(prefix, name, g)
			pin, _ := catalogDigest(g.Manifest)
			err = holdCatalogPublication(held, shard, pin, blocks)
			if err == nil && c.root.CompactOnly {
				err = s.holdCompactRecoveryObjects(ctx, shard, name, g, held)
			}
		}
		if err := errors.Join(err, closeCatalogBlocks(blocks)); err != nil {
			return err
		}
	}
	return nil
}

// VerifiedCatalogAnchor selects the exact root for a new owner base.
func (p *S3BlockPublisher) VerifiedCatalogAnchor(ctx context.Context, prefix string, owner v2part.PartID) (IntakeCatalogAnchor, error) {
	s := p.catalogReadback()
	c, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return IntakeCatalogAnchor{}, err
	}
	if err := s.verifyCatalogClosure(ctx, prefix, c, owner, nil); err != nil {
		return IntakeCatalogAnchor{}, err
	}
	return c.anchor(prefix, owner), s.catalogStillCurrent(ctx, prefix, c)
}

// CommitCatalogCheckpointBase rechecks the verified catalog pointer inside
// the owner CAS. An append or amendment can be retried on the next pass.
func (p *S3BlockPublisher) CommitCatalogCheckpointBase(ctx context.Context, prefix string, l *IntakeJournalLease,
	frontier IntakeCheckpointFrontier, base IntakeCheckpointBase,
) error {
	s := p.catalogReadback()
	c, err := s.committedCatalogMode(ctx, prefix, p.prefix, base.Compact)
	if err != nil {
		return err
	}
	if c.anchor(prefix, frontier.Owner) != base.Catalog {
		return fmt.Errorf("%w: catalog changed before the full checkpoint CAS", ErrS3Incomplete)
	}
	sameCatalog := frontier.Base.Compact == base.Compact && frontier.Base.Catalog != (IntakeCatalogAnchor{})
	if sameCatalog {
		if err := s.verifyCatalogAnchor(ctx, prefix, c, frontier.Owner, frontier.Base.Catalog); err != nil {
			return err
		}
	}
	var verifiedThrough uint64
	if sameCatalog && base.Compact {
		verifiedThrough = frontier.Base.Catalog.Through
	}
	verification := floatVerifyBodies
	if base.Compact && p.writerChecksums {
		verification = floatVerifyArchiveReceipts
	}
	if err := s.verifyCatalogClosureAfter(ctx, prefix, c, frontier.Owner, nil, verifiedThrough, verification); err != nil {
		return err
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	commit := func(call context.Context, _ *catalogFence) error {
		return l.commitCheckpointBase(call, frontier, base, false, func(call context.Context) error {
			return s.catalogStillCurrent(call, prefix, c)
		})
	}
	if sameCatalog && !base.Compact && receipt.etag == "" {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, receipt.state); err != nil {
		return err
	}
	if base.Compact {
		// Managed scopes must commit through the registry cohort. Reader
		// holds alone do not fence an unmanaged append-only scope.
		if receipt.state.Compact != nil {
			return ErrS3CatalogCoverage
		}
		if receipt.state.Floor.Root != "" || receipt.state.Seals != "" && receipt.state.Seals != p.prefix {
			return ErrS3CatalogCoverage
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Shutdown joins this worker before releasing the owner. Complete
		// the CAS and its receipt if cancellation races the final request.
		deadline := time.Now().Add(3 * s.timeout)
		if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
			deadline = limit
		}
		call, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
		defer cancel()
		return commit(call, nil)
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, c.root); err != nil {
		return err
	}
	return s.withCatalogFence(ctx, prefix, p.prefix, receipt, commit)
}

// VerifyCheckpointCatalog authenticates both the owner-pinned catalog root
// and its current successor on restore.
func (p *S3BlockPublisher) VerifyCheckpointCatalog(ctx context.Context, prefix string, owner v2part.PartID, anchor IntakeCatalogAnchor) error {
	if !validBlockUploadsPrefix(prefix) {
		return fmt.Errorf("%w: the owner checkpoint requires a managed catalog", ErrS3Incomplete)
	}
	s := p.catalogReadback()
	c, err := s.committedCatalog(ctx, prefix, p.prefix)
	if err != nil {
		return err
	}
	if err := s.verifyCatalogAnchor(ctx, prefix, c, owner, anchor); err != nil {
		return err
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if receipt.etag == "" {
		return ErrS3CatalogCoverage
	}
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, receipt.state); err != nil {
		return err
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, c.root); err != nil {
		return err
	}
	if err := s.verifyCatalogClosure(ctx, prefix, c, owner, nil); err != nil {
		return err
	}
	return s.catalogStillCurrent(ctx, prefix, c)
}
