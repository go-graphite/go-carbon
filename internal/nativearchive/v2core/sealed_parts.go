package v2core

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/internal/hostcapacity"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var partStage = filepath.Join(firstOwner, "parts", ".compact-stage.sst")

func partDigest(sum v2part.Digest) string { return hex.EncodeToString(sum[:]) }

func partBinding(sum v2part.Digest) []byte {
	return append(bytes.Clone(partPrefix), sum[:]...)
}

func comparePartDigest(a, b part) int { return bytes.Compare(a.info.SHA256[:], b.info.SHA256[:]) }

// An unpublished digest link can outlive a crash. The durable stage link
// proves that this operation created it. Never sweep unknown SST paths.
func (e *Engine) clearPartStage(ctx context.Context) error {
	dir := filepath.Dir(partStage)
	st, err := e.root.Lstat(dir)
	if err != nil {
		return err
	}
	if !st.IsDir() {
		return errors.New("native parts path must be a directory")
	}
	st, err = e.root.Lstat(partStage)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errors.New("native part stage must be a regular file")
	}
	_, digest, err := v2part.FingerprintFile(ctx, e.root, partStage)
	if err != nil {
		return err
	}
	file := retiredFile{retiredPart, partDigest(digest)}
	path := file.path()
	_, live := e.files[path]
	if !live && e.retired[file] == 0 {
		info, err := e.root.Lstat(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return err
		case os.SameFile(st, info):
			if err := e.root.Remove(path); err != nil {
				return err
			}
			// Persist the removal before dropping its proof.
			if err := syncL0Dir(ownerL0FS{e.root}, dir); err != nil {
				return err
			}
		}
	}
	if err := e.root.Remove(partStage); err != nil {
		return err
	}
	return syncL0Dir(ownerL0FS{e.root}, dir)
}

func (e *Engine) stageCompactedPart(ctx context.Context, old part, opts maintenanceOptions) (part, error) {
	// Leave most available space for the owner and other filesystem users.
	free, _, err := hostcapacity.DiskSpace(e.path)
	if err != nil {
		return part{}, err
	}
	limit := min(opts.MaxPartBytes, free/4)
	if limit == 0 {
		return part{}, v2part.ErrPartLimit
	}
	d, err := v2part.ParseDescriptor(old.raw)
	if err != nil {
		return part{}, err
	}
	d.Encoding = v2part.DenseEncoding
	d.VShards = nil
	coverage, source := d.Coverage, d.Source
	policies := make(map[archiveDefinition]bool, len(coverage.Policies))
	for _, p := range coverage.Policies {
		policies[archiveDefinition{p.Archive, p.Digest}] = true
	}
	// The catalog owns policy bindings even when replay adds a row for a
	// metric with no envelope in this particular scope.
	var extra []v2part.ArchivePolicy
	var shards [v2part.VirtualShards]bool
	sealed, err := v2part.StageDenseArchive(ctx, e.root, partStage, d, limit, func(visit func(v2part.ArchiveRow) error) error {
		return mergeArchive(ctx, old.pin, e.pending[d.Scope], func(row v2part.ArchiveRow) error {
			key, err := v2part.Decode(row.Key)
			if err != nil {
				return err
			}
			shards[key.VShard] = true
			if row.Replayed {
				policy, err := e.packed.keyPolicy(key)
				if err != nil {
					return err
				}
				p, order, _, err := sealrollup.ReadRecord(row.Value)
				if err != nil {
					return err
				}
				coverage.MinTime = min(coverage.MinTime, p.Time)
				coverage.MaxTime = max(coverage.MaxTime, p.Time)
				// Resolved replay supplies neither an admission clock nor an
				// expiry proof. Do not copy those claims to rewritten data.
				coverage.MinClock, coverage.MinExpiry, coverage.MaxExpiry = 0, 0, 0
				source.MinOrder = min(source.MinOrder, order)
				source.MaxOrder = max(source.MaxOrder, order)
				id := archiveDefinition{key.Archive, policy.definitionDigest}
				if !policies[id] {
					policies[id] = true
					extra = append(extra, v2part.ArchivePolicy{Archive: id.archive, Digest: id.digest, Definition: policy.definition})
				}
			}
			return visit(row)
		})
	})
	if err != nil {
		return part{}, fmt.Errorf("stage native scope %+v: %w", d.Scope, err)
	}
	if err := opts.reach(partWritten); err != nil {
		return part{}, err
	}
	f, err := e.root.OpenFile(partStage, os.O_RDWR, 0)
	if err != nil {
		return part{}, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return part{}, err
	}
	dir := filepath.Dir(partStage)
	if err := syncL0Dir(ownerL0FS{e.root}, dir); err != nil {
		return part{}, err
	}
	if err := opts.reach(partSynced); err != nil {
		return part{}, err
	}
	if sealed.SHA256 == d.SHA256 {
		// All overlapping replay can lose to an original seal. The
		// catalog still consumes those records without replacing the SST.
		return part{info: PartInfo{Header: v2part.Header{Bytes: sealed.Bytes}}}, nil
	}
	coverage.Records, coverage.Names = sealed.Coverage.Records, sealed.Coverage.Names
	coverage.Policies = append(slices.Clone(coverage.Policies), extra...)
	sealed.Coverage, sealed.Source = coverage, source
	for shard, present := range shards {
		if present {
			sealed.VShards = append(sealed.VShards, uint16(shard))
		}
	}
	raw, err := sealed.MarshalBinary()
	if err != nil {
		return part{}, err
	}
	descriptor, err := sealed.Digest()
	if err != nil {
		return part{}, err
	}
	path := filepath.Join(dir, partFilename(sealed))
	if err := e.root.Link(partStage, path); err != nil {
		return part{}, err
	}
	if err := syncL0Dir(ownerL0FS{e.root}, dir); err != nil {
		return part{}, err
	}
	if err := opts.reach(partLinked); err != nil {
		return part{}, err
	}
	pin, err := v2part.Pin(ctx, e.root, path, sealed)
	if err != nil {
		return part{}, err
	}
	return part{
		info: PartInfo{Name: path, Encoding: sealed.Encoding, Source: sealed.Source, Descriptor: descriptor, Header: pin.Header()},
		raw:  raw, pin: pin,
	}, nil
}
