package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// ValidateIntakeCheckpoint binds the portable checkpoint to the same S3
// destination as its journal and canonical seal publications.
func ValidateIntakeCheckpoint(prefix string, journal *IntakeJournalConfig, blocks *S3BlockUploadConfig) error {
	if prefix == "" {
		return nil
	}
	if !validBlockUploadsPrefix(prefix) {
		return errors.New("invalid Prometheus intake-checkpoint-prefix (letters, digits, hyphens or underscores)")
	}
	if journal == nil || blocks == nil {
		return errors.New("Prometheus intake-checkpoint-prefix requires S3 journal and block publication")
	}
	c := blocks.Read
	if c.Bucket != journal.Bucket || c.Client.Region != journal.Client.Region ||
		c.Client.Endpoint != journal.Client.Endpoint || c.Client.PathStyle != journal.Client.PathStyle {
		return errors.New("Prometheus intake checkpoint, journal and block publication must share an S3 destination")
	}
	return nil
}

func intakeCheckpointKey(prefix string, owner v2part.PartID, last uint64, digest v2part.Digest) string {
	return fmt.Sprintf("prom-intake-checkpoint-v1/%s/%x/%020d/%x", prefix, owner, last, digest)
}

func (p *S3BlockPublisher) PutIntakeCheckpoint(ctx context.Context, prefix string, owner v2part.PartID, last uint64, digest, manifest v2part.Digest, raw []byte) error {
	if err := p.verifyIntakeCheckpointSeal(ctx, owner, last, manifest); err != nil {
		return err
	}
	key := intakeCheckpointKey(prefix, owner, last, digest)
	return p.put(ctx, key, bytes.NewReader(raw), int64(len(raw)), sha256.Sum256(raw))
}

func (p *S3BlockPublisher) verifyIntakeCheckpointSeal(ctx context.Context, owner v2part.PartID, last uint64, manifest v2part.Digest) error {
	committed, err := p.source.readUploadSlot(ctx, p.sealKey(owner, last))
	if err != nil {
		return err
	}
	if committed != manifest {
		return fmt.Errorf("%w: intake checkpoint and committed seal differ at %d", ErrS3Corrupt, last)
	}
	return nil
}

func (p *S3BlockPublisher) ReadIntakeCheckpoint(ctx context.Context, prefix string, owner v2part.PartID, last uint64, digest v2part.Digest, limit int64) ([]byte, error) {
	return p.readIntakeCheckpoint(ctx, intakeCheckpointKey(prefix, owner, last, digest), limit)
}

func (p *S3BlockPublisher) readIntakeCheckpoint(ctx context.Context, key string, limit int64) ([]byte, error) {
	body, err := p.source.get(ctx, key, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err = closeS3Body(body, err); err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: oversized intake checkpoint %q", ErrS3Corrupt, key)
	}
	return raw, nil
}

func (p *S3BlockPublisher) ListIntakeSeals(ctx context.Context, owner v2part.PartID) ([]uint64, error) {
	return p.ListIntakeSealTail(ctx, owner, 0)
}

func (p *S3BlockPublisher) ListIntakeSealTail(ctx context.Context, owner v2part.PartID, through uint64) ([]uint64, error) {
	prefix := sealCommitRoot + p.prefix + "/" + hex.EncodeToString(owner[:]) + "/"
	keys, err := p.source.listSealTail(ctx, prefix, through, 0)
	if err != nil {
		return nil, err
	}
	seals := make([]uint64, 0, len(keys))
	for _, key := range keys {
		last, _ := strconv.ParseUint(strings.TrimPrefix(key, prefix), 10, 64)
		seals = append(seals, last)
	}
	return seals, nil
}

// RestoreIntakeSeal materializes canonical G60 objects, authenticating the
// manifest, descriptors, and all part objects before cache commit.
func (p *S3BlockPublisher) RestoreIntakeSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64) error {
	key := p.sealKey(owner, last)
	pin, err := p.source.readUploadSlot(ctx, key)
	if err != nil {
		return err
	}
	return p.restoreCommittedIntakeSeal(ctx, dir, key, owner, first, last, pin)
}

// RestorePinnedIntakeSeal materializes the exact seal selected by the owner
// for compaction, even after its cached payload has been evicted.
func (p *S3BlockPublisher) RestorePinnedIntakeSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64, pin v2part.Digest) error {
	key := p.sealKey(owner, last)
	if err := p.verifyCommit(ctx, key, pin); err != nil {
		return err
	}
	return p.restoreCommittedIntakeSeal(ctx, dir, key, owner, first, last, pin)
}

func (p *S3BlockPublisher) restoreCommittedIntakeSeal(ctx context.Context, dir, key string, owner v2part.PartID, first, last uint64, pin v2part.Digest) error {
	if seal, err := OpenFloatSeal(ctx, dir, owner, first, last, false); err == nil {
		defer seal.Close()
		if seal.ManifestDigest() != pin {
			return fmt.Errorf("%w: cache seal differs from %q", ErrS3Corrupt, key)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(key, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return err
	}
	m, err := parseFloatSealManifest(raw, owner, first, last, floatIntakeStream)
	if err != nil {
		return err
	}
	return p.materializeIntakeSeal(ctx, dir, key, pin, raw, m)
}

func (p *S3BlockPublisher) restoreIntakeSeal(ctx context.Context, dir, key string, owner v2part.PartID,
	first, last uint64, pin v2part.Digest, raw []byte, m floatSealManifest,
) error {
	if seal, err := OpenFloatSeal(ctx, dir, owner, first, last, false); err == nil {
		defer seal.Close()
		if seal.ManifestDigest() != pin {
			return fmt.Errorf("%w: cache seal differs from %q", ErrS3Corrupt, key)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return p.materializeIntakeSeal(ctx, dir, key, pin, raw, m)
}

func (p *S3BlockPublisher) materializeIntakeSeal(ctx context.Context, dir, key string, pin v2part.Digest,
	raw []byte, m floatSealManifest,
) error {
	parent := filepath.Dir(dir)
	staging := filepath.Join(parent, ".restore-"+filepath.Base(dir))
	if err := os.RemoveAll(staging); err != nil {
		return err
	}
	if err := os.Mkdir(staging, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	root, err := os.OpenRoot(staging)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := openLocalParts(ctx, len(m.Parts), func(ctx context.Context, i int) error {
		name := m.Parts[i]
		return p.restoreIntakeSealPart(ctx, root, key, pin, name, m.Membership[name], m.LateObjects[name])
	}); err != nil {
		return err
	}
	if err := writeNewS3CacheFile(root, floatManifest, bytes.NewReader(raw)); err != nil {
		return err
	}
	if err := syncDirectory(root); err != nil {
		return err
	}
	if err := os.Rename(staging, dir); err != nil {
		return err
	}
	parentRoot, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer parentRoot.Close()
	return syncDirectory(parentRoot)
}

func (p *S3BlockPublisher) restoreIntakeSealPart(ctx context.Context, root *os.Root, key string, pin v2part.Digest, name string, membership, late blob) error {
	var digest v2part.Digest
	_, _ = hex.Decode(digest[:], []byte(name))
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(key, "descriptor", digest), digest, maxDescriptorBytes)
	if err != nil {
		return err
	}
	d, err := parsePartDescriptor(raw)
	if err != nil {
		return err
	}
	if err := root.Mkdir(name, 0700); err != nil {
		return err
	}
	part, err := root.OpenRoot(name)
	if err != nil {
		return err
	}
	defer part.Close()
	refs := []blob{d.Files[0], d.Files[1]}
	kinds := []string{"data", "index"}
	if membership != (blob{}) {
		if d.SourceRows > membership.Bytes-uint64(len(ownerMembershipMagic)) {
			return fmt.Errorf("%w: invalid seal membership index for %q", ErrS3Corrupt, key)
		}
		refs, kinds = append(refs, membership), append(kinds, "membership")
	}
	if late != (blob{}) {
		refs, kinds = append(refs, late), append(kinds, "late")
	}
	for i, ref := range refs {
		kind := kinds[i]
		n := int64(ref.Bytes)
		body, err := p.source.get(ctx, s3ObjectKey(key, kind, ref.SHA256), 0, 0, n)
		if err != nil {
			return err
		}
		hash := sha256.New()
		src := &io.LimitedReader{R: io.TeeReader(body, hash), N: n + 1}
		err = writeNewS3CacheFile(part, ref.Name, src)
		if err = closeS3Body(body, err); err != nil {
			return err
		}
		if src.N != 1 || !bytes.Equal(hash.Sum(nil), ref.SHA256[:]) {
			return fmt.Errorf("%w: intake seal %q part %s %s", ErrS3Corrupt, key, name, kind)
		}
	}
	if late != (blob{}) {
		if _, err := readFloatLate(ctx, part, d.SourceRows, late); err != nil {
			return fmt.Errorf("%w: intake seal %q part %s late: %w", ErrS3Corrupt, key, name, err)
		}
	}
	if err := writeNewS3CacheFile(part, descriptorName, bytes.NewReader(raw)); err != nil {
		return err
	}
	return syncDirectory(part)
}

func writeNewS3CacheFile(root *os.Root, name string, in io.Reader) error {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = io.Copy(f, in); err == nil {
		err = filesync.File(f)
	}
	return errors.Join(err, f.Close())
}
