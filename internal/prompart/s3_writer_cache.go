package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const remoteFloatSealMarker = "remote"

// StageCachedIntakeSeal pins the native files for an archive merge. Cache
// eviction can unlink their original names while the merge holds these links.
// The merge still authenticates the manifest, descriptors and canonical data.
func StageCachedIntakeSeal(ctx context.Context, src, dst string, owner v2part.PartID, first, last uint64, pin v2part.Digest) (staged bool, err error) {
	err = linkCachedIntakeSeal(ctx, src, dst, owner, first, last, pin)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.EXDEV) {
		return false, nil
	}
	return false, err
}

func linkCachedIntakeSeal(ctx context.Context, src, dst string, owner v2part.PartID, first, last uint64, pin v2part.Digest) (err error) {
	root, err := os.OpenRoot(src)
	if err != nil {
		return err
	}
	defer root.Close()
	if _, err := root.Stat(remoteFloatSealMarker); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return os.ErrNotExist
		}
		return err
	}
	m, digest, err := readFloatSealManifest(root, owner, first, last, floatIntakeStream)
	if err != nil {
		return err
	}
	if digest != pin {
		return fmt.Errorf("%w: cached seal manifest differs at %d", ErrS3Corrupt, last)
	}
	if err := os.Mkdir(dst, 0700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if cleanupErr := os.RemoveAll(dst); cleanupErr != nil {
				err = fmt.Errorf("remove partial cached seal stage after %s: %w", err.Error(), cleanupErr)
			}
		}
	}()
	for _, name := range m.Parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		var partPin v2part.Digest
		_, _ = hex.Decode(partPin[:], []byte(name))
		part, err := root.OpenRoot(name)
		if err != nil {
			return err
		}
		d, err := readFloatPartDescriptor(part, partPin, m.Source)
		if err := errors.Join(err, part.Close()); err != nil {
			return err
		}
		if err := os.Mkdir(filepath.Join(dst, name), 0700); err != nil {
			return err
		}
		files := []string{descriptorName, d.Files[0].Name, d.Files[1].Name}
		for _, ref := range [...]blob{m.Membership[name], m.LateObjects[name]} {
			if ref.Name != "" {
				files = append(files, ref.Name)
			}
		}
		for _, file := range files {
			if err := os.Link(filepath.Join(src, name, file), filepath.Join(dst, name, file)); err != nil {
				return err
			}
		}
	}
	return os.Link(filepath.Join(src, floatManifest), filepath.Join(dst, floatManifest))
}

// OpenCachedIntakeSeal opens a manifest-only seal. The local marker records
// that the remote commit was verified before reclaiming the native files.
func (p *S3BlockPublisher) OpenCachedIntakeSeal(ctx context.Context, dir string, id v2part.PartID, first, last uint64, indexed bool) (FloatSeal, bool, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return FloatSeal{}, false, err
	}
	defer root.Close()
	if _, err := root.Stat(remoteFloatSealMarker); errors.Is(err, os.ErrNotExist) {
		return FloatSeal{}, false, nil
	} else if err != nil {
		return FloatSeal{}, true, err
	}
	m, pin, err := readFloatSealManifest(root, id, first, last, floatIntakeStream)
	if err != nil {
		return FloatSeal{}, true, err
	}
	if err := p.VerifySealCommit(ctx, id, last, pin); err != nil {
		return FloatSeal{}, true, err
	}
	expired, err := readFloatExpiry(root, m, pin)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return FloatSeal{}, true, err
	}
	key := p.sealKey(id, last)
	view := FloatSeal{manifestDigest: pin, labelBounds: m.LabelBounds, expired: expired}
	for _, name := range m.Parts {
		if _, dropped := expired.names[name]; dropped {
			continue
		}
		var digest v2part.Digest
		_, _ = hex.Decode(digest[:], []byte(name))
		s := p.source
		raw, err := s.readPinned(ctx, pin, s3ObjectKey(key, "descriptor", digest), digest, maxDescriptorBytes)
		if err != nil {
			return FloatSeal{}, true, err
		}
		d, err := parsePartDescriptor(raw)
		if err != nil {
			return FloatSeal{}, true, err
		}
		if d.Source != m.Source || d.Series == 0 || d.Series != d.SourceRows {
			return FloatSeal{}, true, ErrS3Corrupt
		}
		if err := validateFloatSealLabelBounds(d, m.LabelBounds); err != nil {
			return FloatSeal{}, true, err
		}
		remote := &remoteFloatPart{source: s, key: key, pin: pin, indexed: indexed}
		part := sealedPart{desc: d, floatLazy: &lazyFloatPart{remote: remote, gate: make(chan struct{}, 1)}}
		if ref, ok := m.Membership[name]; ok {
			raw, err := remote.readSidecar(ctx, "membership", ref)
			if err != nil {
				return FloatSeal{}, true, err
			}
			part.membership, err = parseOwnerMembership(d, ref, raw)
			if err != nil {
				return FloatSeal{}, true, err
			}
		}
		if ref, ok := m.LateObjects[name]; ok {
			raw, err := remote.readSidecar(ctx, "late", ref)
			if err != nil {
				return FloatSeal{}, true, err
			}
			part.late, err = parseFloatLate(ctx, d.SourceRows, ref, raw)
			if err != nil {
				return FloatSeal{}, true, err
			}
		} else {
			part.late, err = inlineFloatSealLate(m, d)
			if err != nil {
				return FloatSeal{}, true, err
			}
		}
		view.blocks = append(view.blocks, floatSealReadBlock(part, m.LabelBounds))
	}
	return view, true, nil
}

type remoteFloatPart struct {
	source  *s3ReadSource
	key     string
	pin     v2part.Digest
	indexed bool
}

func (p remoteFloatPart) readSidecar(ctx context.Context, kind string, ref blob) ([]byte, error) {
	if ref.Bytes >= math.MaxInt64 {
		return nil, ErrS3Corrupt
	}
	return p.source.readPinnedSize(ctx, p.pin, s3ObjectKey(p.key, kind, ref.SHA256), ref.SHA256, int64(ref.Bytes), int64(ref.Bytes))
}

func (p remoteFloatPart) open(ctx context.Context, d partDescriptor) (sealedPart, error) {
	part, err := p.source.openIndexWithPolicy(ctx, p.key, p.pin, d, p.indexed)
	if err != nil {
		return sealedPart{}, err
	}
	if err := p.source.openData(ctx, p.source.sealCache, p.key, p.pin, &part); err != nil {
		return sealedPart{}, err
	}
	if p.indexed {
		part.index = compactFloatIndex(part.index.(*queryIndex))
		part.mapFloatIndex()
	}
	return part, nil
}

// RestoreIntakeSealReference installs the verified manifest without
// materializing sample files. The query inventory opens payloads on demand.
func (p *S3BlockPublisher) RestoreIntakeSealReference(ctx context.Context, dir string, id v2part.PartID, first, last uint64) error {
	if _, err := os.Stat(dir); err == nil {
		return nil // An existing copy stays eligible for the local cache.
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	key := p.sealKey(id, last)
	pin, err := p.source.readUploadSlot(ctx, key)
	if err != nil {
		return err
	}
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(key, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return err
	}
	if _, err := parseFloatSealManifest(raw, id, first, last, floatIntakeStream); err != nil {
		return err
	}
	stage := filepath.Join(filepath.Dir(dir), ".restore-"+filepath.Base(dir))
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	root, err := os.OpenRoot(stage)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := writeNewS3CacheFile(root, floatManifest, bytes.NewReader(raw)); err != nil {
		return err
	}
	if err := markRemoteFloatSeal(root); err != nil {
		return err
	}
	if err := os.Rename(stage, dir); err != nil {
		return err
	}
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return err
	}
	defer parent.Close()
	return syncDirectory(parent)
}

func markRemoteFloatSeal(root *os.Root) error {
	err := writeNewS3CacheFile(root, remoteFloatSealMarker, bytes.NewReader(nil))
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return syncDirectory(root)
}

// TrackCachedIntakeSeal records accesses to the native generation while it
// is resident. A single timestamp covers all tenants in the generation.
func (r *Reader) TrackCachedIntakeSeal(last uint64, access *atomic.Int64) {
	r.lockInventory()
	defer r.unlockInventory()
	r.trackSealAccess = true
	for i := r.floatSealed - 1; i >= r.floatArchived; i-- {
		b := &r.blocks[i]
		if !b.uploaded && b.parts[0].desc.Source.MaxOrder == last {
			b.sealAccess = access
		}
	}
}

// EvictCachedIntakeSeal switches the live inventory to remote ranges before
// removing files. Query pins keep file descriptors alive through the swap.
func (p *S3BlockPublisher) EvictCachedIntakeSeal(ctx context.Context, r *Reader, dir, indexes string, id v2part.PartID, first, last uint64, indexed bool) error {
	seal, err := OpenRetiredFloatSeal(dir, id, first, last)
	if err != nil {
		return err
	}
	pin := seal.ManifestDigest()
	if err := p.VerifySealCommit(ctx, id, last, pin); err != nil {
		return err
	}
	remote := &remoteFloatPart{source: p.source, key: p.sealKey(id, last), pin: pin, indexed: indexed}
	if err := r.detachCachedIntakeSeal(ctx, last, remote); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := markRemoteFloatSeal(root); err != nil {
		return err
	}
	return RetireFloatSeal(dir, indexes, id, first, last)
}

func (r *Reader) detachCachedIntakeSeal(ctx context.Context, last uint64, remote *remoteFloatPart) error {
	r.lockInventory()
	defer r.unlockInventory()
	for i := r.floatSealed - 1; i >= r.floatArchived; i-- {
		b := &r.blocks[i]
		part := &b.parts[0]
		if b.uploaded || part.desc.Source.MaxOrder != last {
			continue
		}
		if part.floatLazy != nil {
			part.floatLazy.remote = remote
			part = part.floatLazy.opened
		}
		if part != nil && part.data != nil {
			data := remote.source.partData(remote.source.sealCache, remote.key, remote.pin, part.desc.Files[0])
			src := io.NewSectionReader(part.data, 0, data.size)
			frames, err := scanDataFrames(ctx, src, part.desc, func(frame []byte) error {
				data.digests = append(data.digests, sha256.Sum256(frame))
				return nil
			})
			if err != nil {
				return err
			}
			err = part.data.Close()
			part.data, part.s3Data, part.frames = nil, data, frames
			if err != nil {
				return err
			}
		}
		b.sealAccess = nil
	}
	return nil
}
