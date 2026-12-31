package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	catalogRetiredMarker = "managed-coverage"
	catalogReadLeaseTTL  = 5 * time.Minute
)

// ErrS3CatalogCoverage indicates that loose slots can no longer establish
// completeness for this scope.
var ErrS3CatalogCoverage = fmt.Errorf("%w: incomplete managed catalog coverage", ErrS3Incomplete)

// CatalogHoldKind describes the source of exact external object references.
type CatalogHoldKind string

const (
	CatalogHoldRollback       CatalogHoldKind = "rollback"
	CatalogHoldStatic         CatalogHoldKind = "static"
	CatalogHoldPendingCopy    CatalogHoldKind = "pending-copy"
	catalogHoldPendingPublish CatalogHoldKind = "pending-publish"
	catalogHoldReader         CatalogHoldKind = "reader"
)

type catalogHold struct {
	Kind        CatalogHoldKind
	Keys        []string
	Until       time.Time           // Reader lease plus grace, from S3 time.
	LeaseUntil  *time.Time          `json:",omitempty"` // Managed compact readers record the active lease separately.
	Replacement *catalogReplacement `json:",omitempty"`
}

type managedCatalogState struct {
	Revision   string
	Seals      string
	Floor      catalogPointer
	Holds      map[string]catalogHold
	Fence      string
	FenceUntil time.Time
	Compact    *compactProofRegistry `json:",omitempty"`
}

type catalogStateReceipt struct {
	state managedCatalogState
	etag  string
	now   time.Time
	start time.Time
	clock time.Duration
}

func catalogStateKey(prefix string) string { return catalogRoot + prefix + "/retention" }

func (s *s3ReadSource) readCatalogState(ctx context.Context, prefix string) (catalogStateReceipt, error) {
	start, clock := time.Now(), intakeProofClock()
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	key := catalogStateKey(prefix)
	out, err := s.client.GetObject(call, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
			now, _ := http.ParseTime(response.Response.Header.Get("Date"))
			return catalogStateReceipt{now: now, start: start, clock: clock}, nil
		}
		return catalogStateReceipt{}, err
	}
	raw, err := io.ReadAll(io.LimitReader(out.Body, maxInventoryBytes+1))
	if err = errors.Join(err, out.Body.Close()); err != nil {
		return catalogStateReceipt{}, err
	}
	var state managedCatalogState
	if len(raw) > maxInventoryBytes || aws.ToString(out.ETag) == "" {
		return catalogStateReceipt{}, fmt.Errorf("%w: invalid catalog retirement metadata", ErrS3Corrupt)
	}
	if err := catalogJSON(raw, &state); err != nil {
		return catalogStateReceipt{}, err
	}
	if !validBlockUploadsPrefix(state.Revision) || !validBlockUploadsPrefix(state.Seals) || state.Floor.Root == "" && len(state.Floor.Floors) != 0 ||
		(state.Fence == "") != state.FenceUntil.IsZero() {
		return catalogStateReceipt{}, fmt.Errorf("%w: invalid catalog retirement scope", ErrS3Corrupt)
	}
	if state.Compact != nil && !state.Compact.valid(state.Floor) {
		return catalogStateReceipt{}, fmt.Errorf("%w: invalid compact retention state", ErrS3Corrupt)
	}
	for name, h := range state.Holds {
		if !validBlockUploadsPrefix(name) || !h.valid() {
			return catalogStateReceipt{}, fmt.Errorf("%w: invalid managed catalog hold", ErrS3Corrupt)
		}
	}
	now, err := intakeS3Time(awsmiddleware.GetRawResponse(out.ResultMetadata))
	return catalogStateReceipt{state: state, etag: *out.ETag, now: now, start: start, clock: clock}, err
}

func (h catalogHold) valid() bool {
	if h.Replacement != nil && (h.Kind != catalogHoldPendingPublish || !h.Replacement.valid()) {
		return false
	}
	switch h.Kind {
	case catalogHoldReader:
		if h.Until.IsZero() || h.LeaseUntil != nil && (h.LeaseUntil.IsZero() || h.LeaseUntil.After(h.Until)) {
			return false
		}
	case CatalogHoldRollback, CatalogHoldStatic, CatalogHoldPendingCopy, catalogHoldPendingPublish:
		if !h.Until.IsZero() || h.LeaseUntil != nil {
			return false
		}
	default:
		return false
	}
	return len(h.Keys) != 0 && slices.IsSorted(h.Keys) &&
		!slices.ContainsFunc(h.Keys, func(key string) bool { return key == "" || len(key) > 1024 })
}

func (s *s3ReadSource) putCatalogState(ctx context.Context, prefix, etag string, state managedCatalogState) (string, error) {
	// Keep the ETag from cycling when a fence is acquired and released.
	state.Revision = rand.Text()
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	if len(raw) > maxInventoryBytes {
		return "", errors.New("managed catalog retention state exceeds size limit")
	}
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	digest := sha256.Sum256(raw)
	key := catalogStateKey(prefix)
	input := &s3.PutObjectInput{
		Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(raw), ContentLength: aws.Int64(int64(len(raw))),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest[:])),
	}
	if etag == "" {
		input.IfNoneMatch = aws.String("*")
	} else {
		input.IfMatch = &etag
	}
	out, putErr := s.client.PutObject(call, input)
	if putErr == nil && aws.ToString(out.ETag) != "" {
		return *out.ETag, nil
	}
	// A lost receipt is usable only if the stored bytes match this CAS.
	actual, readErr := s.readCatalogState(ctx, prefix)
	if readErr == nil && actual.etag != "" {
		observed, err := json.Marshal(actual.state)
		if err == nil && bytes.Equal(observed, raw) {
			return actual.etag, nil
		}
	}
	return "", errors.Join(errors.New("managed catalog state CAS was not confirmed"), putErr, readErr)
}

// A coverage marker outlives the mutable registry. An empty registry may
// establish a new scope only when no retirement has happened there.
func (s *s3ReadSource) verifyUnretiredScope(ctx context.Context, prefix, seals string, state managedCatalogState) error {
	if state.Floor.Root != "" {
		return nil
	}
	err := s.readCatalogRetiredMarker(ctx, prefix, seals)
	if errors.Is(err, ErrS3Incomplete) {
		return nil
	}
	return errors.Join(ErrS3CatalogCoverage, err)
}

type catalogFenceError struct {
	wait time.Duration
}

func (e *catalogFenceError) Error() string {
	return ErrS3CatalogCoverage.Error() + ": catalog root changes are fenced by a retention batch"
}

func (e *catalogFenceError) Unwrap() error { return ErrS3CatalogCoverage }

// CatalogFenceWait returns a retry delay only when a bounded catalog fence is
// the sole failure. In particular, a failed lease or lock release rules it out.
func CatalogFenceWait(err error) time.Duration {
	for cause := err; cause != nil; {
		if joined, ok := cause.(interface{ Unwrap() []error }); ok {
			causes := joined.Unwrap()
			if len(causes) != 1 {
				return 0
			}
			cause = causes[0]
		} else {
			cause = errors.Unwrap(cause)
		}
	}
	var fence *catalogFenceError
	if errors.As(err, &fence) {
		return fence.wait
	}
	return 0
}

func (s *s3ReadSource) catalogFenceTTL() time.Duration {
	return intakeLeaseTTL + 2*s.timeout + time.Second
}

func (r catalogStateReceipt) mutable(seals string) error {
	if r.now.IsZero() || r.etag != "" && r.state.Seals != seals {
		return fmt.Errorf("%w: unverified managed catalog scope or clock", ErrS3CatalogCoverage)
	}
	if r.state.Fence != "" && !r.now.After(r.state.FenceUntil) {
		return &catalogFenceError{}
	}
	return nil
}

func (s *s3ReadSource) verifyCatalogFloor(ctx context.Context, prefix string, state managedCatalogState, current queryCatalog) error {
	_, err := s.catalogRetentionFloor(ctx, prefix, state, current)
	return err
}

func (s *s3ReadSource) catalogRetentionFloor(ctx context.Context, prefix string, state managedCatalogState, current queryCatalog) (queryCatalog, error) {
	if state.Seals != "" && state.Seals != current.Seals {
		return queryCatalog{}, fmt.Errorf("%w: catalog seal scope differs", ErrS3CatalogCoverage)
	}
	if state.Floor.Root == "" {
		return queryCatalog{}, nil
	}
	floor, err := s.readCatalog(ctx, prefix, state.Floor)
	if err != nil {
		return queryCatalog{}, errors.Join(ErrS3CatalogCoverage, err)
	}
	if !current.follows(floor) {
		return queryCatalog{}, fmt.Errorf("%w: current catalog regressed from the retirement floor", ErrS3CatalogCoverage)
	}
	return floor, nil
}

func (s *s3ReadSource) installCatalogHold(ctx context.Context, prefix, seals, name string, hold catalogHold, receipt catalogStateReceipt) error {
	if err := receipt.mutable(seals); err != nil {
		return err
	}
	state := receipt.state
	state.Seals, state.Fence, state.FenceUntil = seals, "", time.Time{}
	if state.Holds == nil {
		state.Holds = make(map[string]catalogHold)
	}
	maps.DeleteFunc(state.Holds, func(_ string, h catalogHold) bool {
		return !h.Until.IsZero() && receipt.now.After(h.Until)
	})
	if len(hold.Keys) == 0 {
		delete(state.Holds, name)
	} else {
		if proof := state.Compact; proof != nil {
			for _, key := range hold.Keys {
				if proof.closedLooseKey(seals, key) {
					return fmt.Errorf("%w: loose seal %q can no longer acquire a hold", ErrS3CatalogCoverage, key)
				}
			}
		}
		if state.Compact != nil && hold.Kind != catalogHoldReader &&
			(hold.Kind != state.Holds[name].Kind || !slices.Equal(hold.Keys, state.Holds[name].Keys)) {
			proof := *state.Compact
			if proof.HoldSerial == ^uint64(0) {
				return ErrS3CatalogCoverage
			}
			proof.HoldSerial++
			state.Compact = &proof
		}
		state.Holds[name] = hold
	}
	_, err := s.putCatalogState(ctx, prefix, receipt.etag, state)
	return err
}

// SetCatalogRetentionHold registers the exact source objects required by an
// external rollback, static inventory or pending destination copy. An empty
// key set releases that named root. Its CAS cannot cross a sweep batch.
func (p *S3BlockPublisher) SetCatalogRetentionHold(ctx context.Context, prefix, name string, kind CatalogHoldKind, keys []string) error {
	if !validBlockUploadsPrefix(prefix) || !validBlockUploadsPrefix(name) || strings.HasPrefix(name, "reader-") ||
		strings.HasPrefix(name, compactCopyHoldPrefix) || strings.HasPrefix(name, compactPublishHoldPrefix) ||
		kind == catalogHoldReader || kind == catalogHoldPendingPublish {
		return errors.New("invalid managed catalog hold")
	}
	s := p.catalogReadback()
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, receipt.state); err != nil {
		return err
	}
	if err := receipt.mutable(p.prefix); err != nil {
		return err
	}
	ordered := slices.Clone(keys)
	slices.Sort(ordered)
	hold := catalogHold{Kind: kind, Keys: slices.Compact(ordered)}
	if len(keys) != 0 && !hold.valid() {
		return errors.New("invalid managed catalog hold")
	}
	if proof := receipt.state.Compact; proof != nil && len(hold.Keys) != 0 &&
		(hold.Kind != receipt.state.Holds[name].Kind || !slices.Equal(hold.Keys, receipt.state.Holds[name].Keys)) {
		if err := s.verifyNewCompactHold(ctx, prefix, p.prefix, receipt.state, hold); err != nil {
			return err
		}
	}
	for _, key := range hold.Keys {
		if compact := receipt.state.Compact; compact != nil {
			closed, err := compact.closedProofKey(ctx, s, key)
			if err != nil {
				return err
			}
			if closed || compact.closedLooseKey(p.prefix, key) {
				return fmt.Errorf("%w: proof %q can no longer acquire a hold", ErrS3CatalogCoverage, key)
			}
		}
		call, cancel := context.WithTimeout(ctx, s.timeout)
		_, err := s.client.HeadObject(call, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
		cancel()
		if err != nil {
			return fmt.Errorf("verify managed catalog hold %q: %w", key, err)
		}
		if root, ok := strings.CutPrefix(key, catalogRoot+prefix+"/root/"); ok {
			// A formerly published root document can outlive its
			// payload. The hold CAS must verify the whole named graph
			// against the same registry version that fences deletion.
			if err := s.verifyHeldCatalogRoot(ctx, prefix, root); err != nil {
				return err
			}
		}
	}
	return s.installCatalogHold(ctx, prefix, p.prefix, name, hold, receipt)
}

func (s *s3ReadSource) verifyHeldCatalogRoot(ctx context.Context, prefix, root string) error {
	catalog, err := s.readCatalogRoot(ctx, prefix, root)
	if err != nil {
		return err
	}
	for _, owner := range catalog.Owners {
		for _, g := range owner.Generations {
			blocks, err := s.openCatalogGeneration(ctx, prefix, owner.Owner, g)
			if err != nil {
				return err
			}
			if err := closeCatalogBlocks(blocks); err != nil {
				return err
			}
			if g.Recovery == "" {
				continue
			}
			inventory, err := s.readCatalogSealInventory(ctx, prefix, owner.Owner, g)
			if err != nil {
				return err
			}
			// The canonical recovery generation can be in a different
			// shard after a query amendment.
			canonical := g
			canonical.Manifest = inventory.Query
			keys := make(map[string]struct{})
			if err := s.holdExpiryRecovery(ctx, prefix, owner.Owner, canonical, keys); err != nil {
				return err
			}
			shard := catalogShard(prefix, owner.Owner, canonical)
			pin, _ := catalogDigest(inventory.Canonical)
			blocks, err = s.openFloatPublication(ctx, shard, pin, owner.Owner, g.First, g.Last, floatIntakeStream)
			if err != nil {
				return err
			}
			if err := closeCatalogBlocks(blocks); err != nil {
				return err
			}
			for key := range keys {
				call, cancel := context.WithTimeout(ctx, s.timeout)
				_, err := s.client.HeadObject(call, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
				cancel()
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// CatalogRetentionGuard is only wired to proof reclamation by the private
// constructor. A configured destination is verified with its own client.
func (p *S3BlockPublisher) CatalogRetentionGuard(prefix string, l *IntakeJournalLease, destination *S3ReadConfig) (IntakeRetentionGuard, error) {
	if !validBlockUploadsPrefix(prefix) || l == nil || l.checkpoint == nil {
		return nil, errors.New("proof reclamation requires a managed catalog and owner lease")
	}
	var copySource *s3ReadSource
	var copyPrefix string
	if destination != nil {
		copyPrefix = destination.CatalogPrefix
		if !validBlockUploadsPrefix(copyPrefix) {
			return nil, errors.New("proof reclamation requires a managed destination catalog")
		}
		var err error
		cfg := *destination
		cfg.CacheBytes = 0
		copySource, err = newS3ReadSource(cfg, &Reader{}, ReaderOptions{})
		if err != nil {
			return nil, err
		}
	}
	return func(ctx context.Context, visit func(context.Context, IntakeRetentionRoots) error) error {
		f := l.CheckpointFrontier()
		s := p.catalogReadback()
		c, err := s.committedCatalog(ctx, prefix, p.prefix)
		if err != nil {
			return err
		}
		if f.Base.Catalog != (IntakeCatalogAnchor{}) {
			if err := s.verifyCatalogAnchor(ctx, prefix, c, f.Owner, f.Base.Catalog); err != nil {
				return err
			}
		}
		held := make(map[string]struct{})
		if err := s.verifyCatalogClosure(ctx, prefix, c, f.Owner, held); err != nil {
			return err
		}
		sealThrough := c.anchor(prefix, f.Owner).Through
		var copied committedCatalog
		if copySource != nil {
			copied, err = copySource.committedCatalog(ctx, copyPrefix, p.prefix)
			if err != nil {
				return err
			}
			if !copied.root.follows(c.root) {
				return fmt.Errorf("%w: destination catalog is behind source coverage", ErrS3CatalogCoverage)
			}
			state, err := copySource.readCatalogState(ctx, copyPrefix)
			if err != nil {
				return err
			}
			if err := copySource.verifyUnretiredScope(ctx, copyPrefix, p.prefix, state.state); err != nil {
				return err
			}
			if err := copySource.verifyCatalogFloor(ctx, copyPrefix, state.state, copied.root); err != nil {
				return err
			}
			if err := copySource.verifyCatalogClosure(ctx, copyPrefix, copied, f.Owner, nil); err != nil {
				return err
			}
			sealThrough = matchingCatalogSeals(c.root, copied.root, hex.EncodeToString(f.Owner[:]))
		}
		var verifyDestination func(context.Context) error
		if copySource != nil {
			verifyDestination = func(call context.Context) error {
				return copySource.catalogStillCurrent(call, copyPrefix, copied)
			}
		}
		return p.guardCatalogBatch(ctx, prefix, c, f, sealThrough, held, verifyDestination, visit)
	}, nil
}

// A destination may be ahead, but retirement requires the same query
// closure over the retired prefix. Higher revisions alone prove no parity.
func matchingCatalogSeals(source, destination queryCatalog, owner string) uint64 {
	i, local := source.owner(owner)
	j, remote := destination.owner(owner)
	if !local || !remote {
		return 0
	}
	var through uint64
	for n, a := range source.Owners[i].Generations {
		if n >= len(destination.Owners[j].Generations) {
			break
		}
		b := destination.Owners[j].Generations[n]
		if a.First != b.First || a.Last != b.Last || a.Manifest != b.Manifest ||
			a.Seal != b.Seal || !slices.Equal(a.Tenants, b.Tenants) {
			break
		}
		through = a.Last
	}
	return through
}

func (p *S3BlockPublisher) guardCatalogBatch(ctx context.Context, prefix string, c committedCatalog, f IntakeCheckpointFrontier, sealThrough uint64,
	held map[string]struct{}, verifyDestination func(context.Context) error, visit func(context.Context, IntakeRetentionRoots) error,
) error {
	s := p.catalogReadback()
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if f.Base.Catalog != (IntakeCatalogAnchor{}) && receipt.etag == "" {
		return ErrS3CatalogCoverage
	}
	state := &receipt.state
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, *state); err != nil {
		return err
	}
	if err := s.verifyCatalogFloor(ctx, prefix, *state, c.root); err != nil {
		return err
	}
	if state.Floor.Root != "" {
		held[catalogRoot+prefix+"/root/"+state.Floor.Root] = struct{}{}
	}
	if f.Base.Catalog != (IntakeCatalogAnchor{}) {
		held[catalogRoot+prefix+"/root/"+hex.EncodeToString(f.Base.Catalog.Root[:])] = struct{}{}
	}
	maps.DeleteFunc(state.Holds, func(_ string, h catalogHold) bool {
		if !h.Until.IsZero() && receipt.now.After(h.Until) {
			return true
		}
		for _, key := range h.Keys {
			held[key] = struct{}{}
		}
		return false
	})
	anchor := c.anchor(prefix, f.Owner)
	rootRaw, err := json.Marshal(slices.Sorted(maps.Keys(held)))
	if err != nil {
		return err
	}
	hash := sha256.New()
	hash.Write(anchor.Root[:])
	hash.Write(rootRaw)
	roots := IntakeRetentionRoots{
		Digest: v2part.Digest(hash.Sum(nil)), Held: held, CatalogThrough: anchor.Through, Catalog: anchor, SealThrough: sealThrough,
	}
	return s.withCatalogFence(ctx, prefix, p.prefix, receipt, func(call context.Context, fence *catalogFence) error {
		if err := s.catalogStillCurrent(call, prefix, c); err != nil {
			return err
		}
		if verifyDestination != nil {
			if err := verifyDestination(call); err != nil {
				return err
			}
		}
		if f.Base.Catalog != (IntakeCatalogAnchor{}) {
			if fence.state.Floor.Root != c.pointer.Root {
				if err := fence.advanceFloor(call, c.pointer); err != nil {
					return err
				}
			}
			if err := p.verifyCatalogRetiredMarker(call, prefix); err != nil {
				return err
			}
		}
		return visit(call, roots)
	})
}

func (s *s3ReadSource) readCatalogRetiredMarker(ctx context.Context, prefix, seals string) error {
	key := sealCommitRoot + seals + "/" + catalogRetiredMarker
	pin := sha256.Sum256([]byte(prefix))
	_, err := s.readPinnedSize(ctx, pin, key, pin, int64(len(prefix)), int64(len(prefix)))
	return err
}

func (p *S3BlockPublisher) verifyCatalogRetiredMarker(ctx context.Context, prefix string) error {
	// Legacy discovery sees this immutable marker in its ordinary slot LIST.
	key := sealCommitRoot + p.prefix + "/" + catalogRetiredMarker
	raw := []byte(prefix)
	pin := sha256.Sum256(raw)
	s := p.catalogReadback()
	err := s.readCatalogRetiredMarker(ctx, prefix, p.prefix)
	if !errors.Is(err, ErrS3Incomplete) {
		return err
	}
	if err := p.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
		return err
	}
	return s.readCatalogRetiredMarker(ctx, prefix, p.prefix)
}

type catalogFence struct {
	source *s3ReadSource
	prefix string
	state  managedCatalogState
	etag   string
}

func (f *catalogFence) advanceFloor(ctx context.Context, floor catalogPointer) error {
	state := f.state
	state.Floor = floor
	return f.update(ctx, state)
}

func (f *catalogFence) update(ctx context.Context, state managedCatalogState) error {
	var requestTime time.Duration
	if state.Compact != nil || f.state.Compact != nil {
		requestTime = f.source.timeout
	}
	if err := checkCatalogFence(ctx, requestTime); err != nil {
		return err
	}
	etag, err := f.source.putCatalogState(ctx, f.prefix, f.etag, state)
	if err == nil {
		f.state, f.etag = state, etag
	}
	return err
}

type catalogFenceKey struct{}

type catalogFenceWindow struct {
	receipt catalogStateReceipt
	parent  *catalogFenceWindow
}

func (r catalogStateReceipt) fenceRemaining() time.Duration {
	now := intakeProofClock()
	if now == 0 || now < r.clock {
		return 0
	}
	return intakeLeaseSafe - max(time.Since(r.start), now-r.clock)
}

func checkCatalogFence(ctx context.Context, requestTime time.Duration) error {
	if fence, ok := ctx.Value(catalogFenceKey{}).(*catalogFenceWindow); ok {
		for ; fence != nil; fence = fence.parent {
			if fence.receipt.fenceRemaining() <= requestTime {
				return ErrIntakeFenced
			}
		}
	}
	return ctx.Err()
}

// The state CAS serializes catalog pointer swaps, external hold updates and
// deletion batches. After an interrupted operation the lease can be stolen
// only after the server-time window, which exceeds the local safety window.
func (s *s3ReadSource) withCatalogFence(ctx context.Context, prefix, seals string, receipt catalogStateReceipt,
	run func(context.Context, *catalogFence) error,
) (err error) {
	if err := checkCatalogFence(ctx, s.timeout); err != nil {
		return err
	}
	if err := receipt.mutable(seals); err != nil {
		var held *catalogFenceError
		if receipt.clock != 0 && errors.As(err, &held) {
			remaining := receipt.state.FenceUntil.Sub(receipt.now)
			limit := s.catalogFenceTTL()
			if remaining <= limit {
				// Equality still fences mutations. Allow for the next S3 Date
				// tick within the same wait bound.
				held.wait = remaining + min(time.Second, limit-remaining)
			}
		}
		return err
	}
	if receipt.clock == 0 {
		return errors.New("managed catalog changes require a suspend-aware clock")
	}
	state := receipt.state
	state.Seals = seals
	state.Fence = rand.Text()
	state.FenceUntil = receipt.now.Add(s.catalogFenceTTL())
	etag, err := s.putCatalogState(ctx, prefix, receipt.etag, state)
	if err != nil {
		return err
	}
	fence := catalogFence{source: s, prefix: prefix, state: state, etag: etag}
	defer func() {
		fence.state.Fence, fence.state.FenceUntil = "", time.Time{}
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
		defer cancel()
		_, releaseErr := s.putCatalogState(call, prefix, fence.etag, fence.state)
		err = errors.Join(err, releaseErr)
	}()
	remaining := receipt.fenceRemaining()
	if remaining <= 0 {
		return ErrIntakeFenced
	}
	call, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	parent, _ := ctx.Value(catalogFenceKey{}).(*catalogFenceWindow)
	return run(context.WithValue(call, catalogFenceKey{}, &catalogFenceWindow{receipt: receipt, parent: parent}), &fence)
}

func holdCatalogPublication(held map[string]struct{}, shard string, pin v2part.Digest, blocks []sealedBlock) error {
	held[s3ObjectKey(shard, "manifest", pin)] = struct{}{}
	for _, block := range blocks {
		for _, part := range block.parts {
			desc, err := part.desc.seal()
			if err != nil {
				return err
			}
			held[s3ObjectKey(shard, "descriptor", sha256.Sum256(desc))] = struct{}{}
			for i, kind := range [...]string{"data", "index"} {
				held[s3ObjectKey(shard, kind, part.desc.Files[i].SHA256)] = struct{}{}
			}
			if table := part.desc.FrameTable; table != nil {
				held[s3ObjectKey(shard, "frames", table.SHA256)] = struct{}{}
			}
		}
	}
	return nil
}
