package prompart

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"golang.org/x/sync/errgroup"
)

// CompactCatalogCopy lists the exact immutable objects to copy. The caller
// creates the objects with CopyObjectInput (or equivalent conditional
// writes using the specified storage classes) and then calls
// CommitCompactCatalogCopy with the same attempt.
type CompactCatalogCopy struct {
	Root    string
	Through uint64
	Objects []CompactCatalogCopyObject

	verified *compactClosureReceipt
}

type CompactCatalogCopyObject struct {
	Source, Destination string
	StorageClass        types.StorageClass
}

// CopyObjectInput creates the destination object without replacing an
// existing key. CommitCompactCatalogCopy verifies the resulting closure,
// including any objects left by an earlier attempt.
func (o CompactCatalogCopyObject) CopyObjectInput(sourceBucket, destinationBucket string) *s3.CopyObjectInput {
	return catalogCopyInput(sourceBucket, destinationBucket, o.Source, o.Destination, o.StorageClass)
}

// CompactCatalogCopyReceipt binds the source root to the independently
// verified destination pointer in the enrolled bucket and prefix.
type CompactCatalogCopyReceipt struct {
	Attempt  string
	Root     string
	ETag     string
	Through  uint64
	Observed time.Time
}

func (c CompactCatalogCopyReceipt) valid() bool {
	return validBlockUploadsPrefix(c.Attempt) && validRetentionDigest(c.Root) &&
		c.ETag != "" && len(c.ETag) <= 256 && c.Through != 0 && !c.Observed.IsZero()
}

const compactCopyHoldPrefix = "compact-copy-"

// SyncCompactCatalog resumes the owner's pending copy or verifies a new
// root. One scheduled worker uses these two attempt names. The committed
// receipt selects the other name, even after an uncertain commit or restart.
func (r *IntakeReclaimer) SyncCompactCatalog(ctx context.Context) error {
	m := r.compact
	if m == nil || m.destination == nil {
		return ErrS3CatalogCoverage
	}
	source := m.publisher.catalogReadback()
	current, err := source.committedCatalogMode(ctx, m.prefix, m.publisher.prefix, true)
	if err != nil {
		return err
	}
	state, err := source.readCatalogState(ctx, m.prefix)
	if err != nil {
		return err
	}
	proof := state.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding {
		return ErrS3CatalogCoverage
	}
	attempt := "owner-sync-a"
	if proof.Mirror != nil && proof.Mirror.Attempt == attempt {
		attempt = "owner-sync-b"
	}
	target := current
	if m.finalMirror {
		target, _, err = finalCompactCopyRoot(current)
		if err != nil {
			return err
		}
	}
	if target.pointer.Root == "" && state.state.Holds[compactCopyHoldPrefix+attempt].Kind == "" {
		return nil // No contiguous final coverage yet.
	}
	if proof.Mirror != nil && proof.Mirror.Root == target.pointer.Root &&
		state.state.Holds[compactCopyHoldPrefix+attempt].Kind == "" {
		mirror, receipt, _, err := m.readDestinationCatalog(ctx, m.publisher.prefix, r.owner)
		if err != nil {
			return err
		}
		if proof.Mirror.matches(mirror, receipt) {
			return nil
		}
	}
	plan, err := r.BeginCompactCatalogCopy(ctx, attempt)
	if err != nil {
		return err
	}
	var tags *compactWriteTags
	if m.destination.supportsCompactContentETags() {
		tags = &compactWriteTags{}
	}
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(cap(m.publisher.slots))
	for _, obj := range plan.Objects {
		if work.Err() != nil {
			break
		}
		group.Go(func() error {
			out, err := m.publisher.copyCatalogObjectTo(work, m.destination, obj.Source, obj.Destination, obj.StorageClass)
			if err == nil && tags != nil && out.CopyObjectResult != nil {
				result := out.CopyObjectResult
				tags.record(obj.Destination, result.ETag, result.ChecksumSHA256, result.ChecksumType, out.ServerSideEncryption,
					out.SSECustomerAlgorithm != nil || out.SSEKMSKeyId != nil)
			}
			if err != nil && !compactPreconditionFailed(err) {
				return fmt.Errorf("copy compact catalog object %q: %w", obj.Destination, err)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	_, err = r.commitCompactCatalogCopy(ctx, attempt, tags, plan.verified)
	return err
}

// Probe conditional creation across the configured buckets without changing
// a catalog key. The source probe supplies the disposable object.
func (m *compactProofReclaimer) probeConditionalCopy(ctx context.Context, source string) (err error) {
	token := source[strings.LastIndexByte(source, '/')+1:]
	key := catalogRoot + m.copyPrefix + "/conditional-probe/" + token
	out, err := m.publisher.copyCatalogObjectTo(ctx, m.destination, source, key, "")
	if err != nil {
		return fmt.Errorf("probe compact mirror CopyObject: %w", err)
	}
	if out.CopyObjectResult == nil || aws.ToString(out.CopyObjectResult.ETag) == "" {
		return errors.New("compact mirror CopyObject did not report an ETag")
	}
	etag := out.CopyObjectResult.ETag
	defer func() {
		d := m.destination
		call, cancel := context.WithTimeout(ctx, d.timeout)
		_, deleteErr := d.client.DeleteObject(call, &s3.DeleteObjectInput{Bucket: &d.bucket, Key: &key, IfMatch: etag})
		cancel()
		err = errors.Join(err, deleteErr)
		if deleteErr == nil {
			_, headErr := headRetentionObject(ctx, d.client, d.bucket, d.timeout, key)
			if !errors.Is(headErr, fs.ErrNotExist) {
				err = errors.Join(err, errors.New("compact mirror copy probe did not become absent"), headErr)
			}
		}
	}()
	body, err := m.destination.get(ctx, key, 0, 0, int64(len(token)))
	if err != nil {
		return err
	}
	raw, err := io.ReadAll(io.LimitReader(body, int64(len(token)+1)))
	if err := closeS3Body(body, err); err != nil {
		return err
	}
	if string(raw) != token {
		return errors.New("compact mirror copy probe identity changed")
	}
	_, err = m.publisher.copyCatalogObjectTo(ctx, m.destination, source, key, "")
	if !compactPreconditionFailed(err) {
		return errors.Join(errors.New("compact mirror CopyObject did not enforce If-None-Match"), err)
	}
	return nil
}

func compactPreconditionFailed(err error) bool {
	var response *smithyhttp.ResponseError
	return errors.As(err, &response) && response.HTTPStatusCode() == http.StatusPreconditionFailed
}

func (r *IntakeReclaimer) BeginCompactCatalogCopy(ctx context.Context, attempt string) (CompactCatalogCopy, error) {
	var copyPlan CompactCatalogCopy
	m := r.compact
	name := compactCopyHoldPrefix + attempt
	if m == nil || m.destination == nil || !validBlockUploadsPrefix(attempt) || !validBlockUploadsPrefix(name) {
		return copyPlan, ErrS3CatalogCoverage
	}
	s, prefix, seals := m.publisher.catalogReadback(), m.prefix, m.publisher.prefix
	state, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return copyPlan, err
	}
	proof := state.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding ||
		proof.Mirror != nil && proof.Mirror.Attempt == attempt {
		return copyPlan, ErrS3CatalogCoverage
	}
	current, err := s.committedCatalogMode(ctx, prefix, seals, true)
	if err != nil {
		return copyPlan, err
	}
	root, err := m.heldCopyRoot(ctx, s, state.state, name, current)
	if err != nil {
		return copyPlan, err
	}
	if root.pointer.Root == "" {
		root = current
		if m.finalMirror {
			projected, raw, err := finalCompactCopyRoot(root)
			if err != nil || projected.pointer.Root == "" {
				return copyPlan, errors.Join(err, ErrS3CatalogCoverage)
			}
			root = projected
			if raw != nil {
				pin := mustCatalogPin(root.pointer.Root)
				key := catalogRoot + prefix + "/root/" + root.pointer.Root
				if err := m.publisher.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
					return copyPlan, err
				}
			}
		}
	}
	keys := make(map[string]struct{})
	parent, err := m.compactCopyParent(ctx, root, proof.Mirror, r.owner)
	if err != nil {
		return copyPlan, err
	}
	var verified *compactClosureReceipt
	if parent == nil {
		verified, err = m.verifyClosure(ctx, root, r.owner, false, keys, floatVerifySampleReceipt, queryCatalog{})
	} else {
		input := compactClosureInputs{previous: m.primaryClosure.latest.Load(), copyParent: parent}
		verified, err = s.verifyCompactClosure(ctx, prefix, root, r.owner, m.binding, false, input, keys, floatVerifySampleReceipt)
	}
	if err != nil {
		return copyPlan, err
	}
	ordered := slices.Sorted(maps.Keys(keys))
	sourceRoot := catalogRoot + prefix + "/"
	targetRoot := catalogRoot + m.copyPrefix + "/"
	sourceShard := s3PublicationRoot + hex.EncodeToString([]byte(sourceRoot+"generation/"))
	targetShard := s3PublicationRoot + hex.EncodeToString([]byte(targetRoot+"generation/"))
	toCopy := ordered
	if parent != nil {
		newKeys := map[string]struct{}{sourceRoot + "root/" + root.pointer.Root: {}}
		owner := root.root.Owners[0]
		for i, g := range owner.Generations {
			if _, ok := compactClosureArchive(parent, g); ok {
				continue
			}
			shard := catalogShard(prefix, owner.Owner, g)
			a := verified.Archive[i]
			for j := range a.Objects {
				newKeys[a.key(shard, j)] = struct{}{}
			}
		}
		toCopy = slices.Sorted(maps.Keys(newKeys))
	}
	copyPlan = CompactCatalogCopy{Root: root.pointer.Root, Through: root.anchor(prefix, r.owner).Through,
		Objects: make([]CompactCatalogCopyObject, 0, len(toCopy)), verified: verified}
	for _, key := range toCopy {
		object := CompactCatalogCopyObject{Source: key}
		if suffix, ok := strings.CutPrefix(key, sourceRoot); ok {
			object.Destination = targetRoot + suffix
		} else if suffix, ok := strings.CutPrefix(key, sourceShard); ok {
			object.Destination = targetShard + suffix
			// The encoded shard comes before the object kind and digest.
			if _, path, ok := strings.Cut(suffix, "/"); ok && strings.HasPrefix(path, "data/") {
				object.StorageClass = m.publisher.compactDataClass
			}
		} else {
			return CompactCatalogCopy{}, ErrS3CatalogCoverage
		}
		copyPlan.Objects = append(copyPlan.Objects, object)
	}
	if old := state.state.Holds[name]; old.Kind != "" && (old.Kind != CatalogHoldPendingCopy || !slices.Equal(old.Keys, ordered)) {
		return CompactCatalogCopy{}, ErrS3CatalogCoverage
	}
	if err := s.verifyManagedCompactRoot(ctx, prefix, state.state, current.root, true); err != nil {
		return CompactCatalogCopy{}, err
	}
	if err := s.catalogStillCurrent(ctx, prefix, current); err != nil {
		return CompactCatalogCopy{}, err
	}
	hold := catalogHold{Kind: CatalogHoldPendingCopy, Keys: ordered}
	if !hold.valid() {
		return CompactCatalogCopy{}, ErrS3CatalogCoverage
	}
	if !m.finalMirror || state.state.Holds[name].Kind == "" {
		if err := s.installCatalogHold(ctx, prefix, seals, name, hold, state); err != nil {
			return CompactCatalogCopy{}, err
		}
	}
	return copyPlan, nil
}

// The durable receipt and the destination floor must name the same exact
// predecessor as the structural receipt. An uncertain CAS or cold cache
// takes the complete copy and verification path.
func (m *compactProofReclaimer) compactCopyParent(ctx context.Context, next committedCatalog, receipt *CompactCatalogCopyReceipt,
	owner v2part.PartID,
) (*compactClosureReceipt, error) {
	if !m.finalMirror || receipt == nil {
		return nil, nil
	}
	parent := m.mirrorClosure.latest.Load()
	if parent == nil || parent.Root != receipt.Root || !next.root.follows(parent.Catalog) {
		return nil, nil
	}
	previous, state, _, err := m.readDestinationCatalog(ctx, m.publisher.prefix, owner)
	if err != nil || !receipt.matches(previous, state) || state.state.Floor.Root != receipt.Root {
		return nil, err
	}
	return parent, nil
}

func (m *compactProofReclaimer) heldCopyRoot(ctx context.Context, s *s3ReadSource, state managedCatalogState, name string,
	current committedCatalog,
) (committedCatalog, error) {
	var result committedCatalog
	h := state.Holds[name]
	if h.Kind == "" {
		return result, nil
	}
	if h.Kind != CatalogHoldPendingCopy {
		return result, ErrS3CatalogCoverage
	}
	for _, key := range h.Keys {
		id, ok := strings.CutPrefix(key, catalogRoot+m.prefix+"/root/")
		if !ok {
			continue
		}
		if result.pointer.Root != "" {
			return committedCatalog{}, ErrS3CatalogCoverage
		}
		root, err := s.readCatalogRoot(ctx, m.prefix, id)
		if err != nil {
			return result, err
		}
		result = committedCatalog{pointer: catalogPointer{Root: id, Floors: root.floors()}, root: root}
	}
	if result.pointer.Root == "" || !current.root.follows(result.root) {
		return committedCatalog{}, ErrS3CatalogCoverage
	}
	if m.finalMirror && result.root.Owners[0].finalCompactPrefix() != len(result.root.Owners[0].Generations) {
		return committedCatalog{}, ErrS3CatalogCoverage
	}
	return result, nil
}

// CommitCompactCatalogCopy verifies the uploaded immutable payload in the
// destination bucket, advances its pointer under the destination fence, then
// records the primary receipt and releases the hold in one registry CAS.
func (r *IntakeReclaimer) CommitCompactCatalogCopy(ctx context.Context, attempt string) (CompactCatalogCopyReceipt, error) {
	return r.commitCompactCatalogCopy(ctx, attempt, nil, nil)
}

func (r *IntakeReclaimer) commitCompactCatalogCopy(ctx context.Context, attempt string, tags *compactWriteTags,
	verifiedSource *compactClosureReceipt,
) (CompactCatalogCopyReceipt, error) {
	var result CompactCatalogCopyReceipt
	m := r.compact
	name := compactCopyHoldPrefix + attempt
	if m == nil || m.destination == nil || !validBlockUploadsPrefix(attempt) || !validBlockUploadsPrefix(name) {
		return result, ErrS3CatalogCoverage
	}
	s, d, seals := m.publisher.catalogReadback(), m.destination, m.publisher.prefix
	primary, err := s.readCatalogState(ctx, m.prefix)
	if err != nil {
		return result, err
	}
	proof := primary.state.Compact
	if proof == nil || !proof.Ready || proof.ReadOnly || proof.Binding != r.binding {
		return result, ErrS3CatalogCoverage
	}
	current, err := s.committedCatalogMode(ctx, m.prefix, seals, true)
	if err != nil {
		return result, err
	}
	if err := s.verifyManagedCompactRoot(ctx, m.prefix, primary.state, current.root, true); err != nil {
		return result, err
	}
	previous, remote, _, err := m.readDestinationCatalog(ctx, seals, r.owner)
	if err != nil {
		return result, err
	}
	verified, err := m.verifyClosure(ctx, previous, r.owner, true, nil, floatVerifySampleReceipt, queryCatalog{})
	if err != nil {
		return result, err
	}
	if proof.Mirror != nil && proof.Mirror.Attempt == attempt {
		if proof.Mirror.matches(previous, remote) {
			return *proof.Mirror, nil
		}
		return result, ErrS3CatalogCoverage
	}
	held, err := m.heldCopyRoot(ctx, s, primary.state, name, current)
	if err != nil || held.pointer.Root == "" {
		return result, errors.Join(err, ErrS3CatalogCoverage)
	}
	root, err := d.readCatalogRoot(ctx, m.copyPrefix, held.pointer.Root)
	if err != nil {
		return result, err
	}
	if !root.follows(previous.root) ||
		proof.Mirror != nil && (remote.now.Before(proof.Mirror.Observed) || root.Owners[0].LooseAfter < proof.Mirror.Through) {
		return result, ErrS3CatalogCoverage
	}
	copied := committedCatalog{root: root, pointer: catalogPointer{Root: held.pointer.Root, Floors: root.floors()}}
	if verifiedSource == nil {
		verifiedSource = m.primaryClosure.latest.Load()
	}
	input := compactClosureInputs{checked: verified, copiedFrom: verifiedSource}
	closure, err := d.verifyCompactClosure(ctx, m.copyPrefix, copied, r.owner, m.binding, true, input, nil, floatVerifySampleReceipt)
	if err != nil {
		return result, err
	}
	if tags != nil {
		for i, g := range root.Owners[0].Generations {
			tags.attach(catalogShard(m.copyPrefix, hex.EncodeToString(r.owner[:]), g), &closure.Archive[i])
		}
	}
	err = d.withCatalogFence(ctx, m.copyPrefix, seals, remote, func(call context.Context, destination *catalogFence) error {
		return s.withCatalogFence(call, m.prefix, seals, primary, func(call context.Context, source *catalogFence) error {
			if err := s.catalogStillCurrent(call, m.prefix, current); err != nil {
				return err
			}
			if err := d.catalogStillCurrent(call, m.copyPrefix, previous); err != nil {
				return err
			}
			return r.fenced(call, proof.Base, func(call context.Context) error {
				if previous.pointer.Root != copied.pointer.Root {
					raw, err := json.Marshal(copied.pointer)
					if err != nil {
						return err
					}
					writer := S3BlockPublisher{source: d, slots: make(chan struct{}, 1)}
					if err := writer.advanceCatalog(call, m.copyPrefix, previous.etag, raw, nil); err != nil {
						return err
					}
				}
				actual, err := d.committedCatalogMode(call, m.copyPrefix, seals, true)
				if err != nil || actual.pointer.Root != copied.pointer.Root || actual.etag == "" {
					return errors.Join(ErrS3CatalogCoverage, err)
				}
				if err := destination.advanceFloor(call, actual.pointer); err != nil {
					return err
				}
				result = CompactCatalogCopyReceipt{Attempt: attempt, Root: actual.pointer.Root, ETag: actual.etag,
					Through: actual.anchor(m.copyPrefix, r.owner).Through, Observed: remote.now}
				state := source.state
				next := *state.Compact
				next.Mirror = &result
				state.Compact = &next
				state.Holds = maps.Clone(state.Holds)
				delete(state.Holds, name)
				return source.update(call, state)
			})
		})
	})
	if err != nil {
		return CompactCatalogCopyReceipt{}, err
	}
	m.mirrorClosure.store(closure)
	return result, nil
}

// Publication already checked the sample frames at this digest. Copy
// verification needs to prove the same bytes are present, without building
// frame locations and digests for a reader that will never serve queries.
func (s *s3ReadSource) verifyCompactCopyData(ctx context.Context, shard string, pin v2part.Digest, part *sealedPart) error {
	ref := part.desc.Files[0]
	key := s3ObjectKey(shard, "data", ref.SHA256)
	head, err := s.headCompactObject(ctx, key, true)
	if err != nil {
		return s3ReadError("HEAD", key, err)
	}
	if head.ContentLength != nil && *head.ContentLength != int64(ref.Bytes) {
		return fmt.Errorf("%w: sample object length differs for %q", ErrS3Corrupt, key)
	}
	// Some stores omit the checksum type, or return a multipart checksum
	// which cannot be compared to the descriptor's full-object SHA-256.
	if head.ChecksumType == "" || head.ChecksumType == types.ChecksumTypeFullObject {
		checksum := aws.ToString(head.ChecksumSHA256)
		if len(checksum) == base64.StdEncoding.EncodedLen(len(ref.SHA256)) {
			decoded, err := base64.StdEncoding.Strict().DecodeString(checksum)
			if err == nil && len(decoded) == len(ref.SHA256) {
				if v2part.Digest(decoded) != ref.SHA256 {
					return fmt.Errorf("%w: sample object checksum differs for %q", ErrS3Corrupt, key)
				}
				if head.ContentLength != nil {
					return nil
				}
			}
		}
	}
	return s.openData(ctx, nil, shard, pin, part)
}

func (c CompactCatalogCopyReceipt) matches(root committedCatalog, receipt catalogStateReceipt) bool {
	return c.Root == root.pointer.Root && c.ETag == root.etag && !receipt.now.Before(c.Observed) &&
		len(root.root.Owners) == 1 && c.Through == root.root.Owners[0].LooseAfter
}
