package prompart

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// A negative inventory can only defer work. Any uncertainty leaves
// discovery and deletion to the fenced sweep, with fresh closure verification.
func (r *IntakeReclaimer) compactExpiryInventoryEmpty(ctx context.Context, f IntakeCheckpointFrontier, state catalogStateReceipt) bool {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m := r.managedExpiry
	s, seals := m.publisher.catalogReadback(), m.publisher.prefix
	proof := state.state.Compact
	if proof.Mirror == nil || proof.Owner != f.Owner || state.mutable(seals) != nil ||
		hasPendingCompactPublication(state.state) {
		return false
	}
	current, err := s.committedCatalogMode(ctx, m.prefix, seals, true)
	if err != nil || state.state.Floor.Root != current.pointer.Root {
		return false
	}

	// Start at the beginning even when a prior guarded sweep left a cursor.
	j := r.lease.journal
	plans, complete := compactExpiryInventoryPage(ctx, j.client, j.bucket, r.planPrefix, j.timeout, 1)
	if !complete || len(plans) != 0 {
		return false
	}
	if s.verifyManagedCompactRoot(ctx, m.prefix, state.state, current.root, true) != nil ||
		s.verifyCatalogAnchor(ctx, m.prefix, current, f.Owner, f.Base.Catalog) != nil {
		return false
	}
	destination, mirror, _, err := m.readDestinationCatalog(ctx, seals, f.Owner)
	if err != nil || mirror.mutable(seals) != nil ||
		mirror.state.Floor.Root != destination.pointer.Root || !proof.Mirror.matches(destination, mirror) {
		return false
	}
	for range r.compactChildCandidates(current, destination) {
		return false
	}
	pin := hex.EncodeToString(f.Base.Catalog.Root[:])
	_, complete = s.compactExpiryRootInventory(ctx, m.prefix, current.pointer.Root, pin, true)
	if !complete {
		return false
	}
	foundPin, complete := m.destination.compactExpiryRootInventory(ctx, m.copyPrefix, destination.pointer.Root, pin, false)
	if !complete {
		return false
	}
	if foundPin {
		anchor := f.Base.Catalog
		anchor.Scope = catalogScope(m.copyPrefix, seals)
		if m.destination.verifyCatalogAnchor(ctx, m.copyPrefix, destination, f.Owner, anchor) != nil {
			return false
		}
	}

	// Confirm that the pointers and the registries which supplied the pins
	// still agree after listing. Subsequent publication can wait for the next tick.
	if s.catalogStillCurrent(ctx, m.prefix, current) != nil ||
		m.destination.catalogStillCurrent(ctx, m.copyPrefix, destination) != nil {
		return false
	}
	primaryAfter, err := s.readCatalogState(ctx, m.prefix)
	if err != nil || primaryAfter.etag != state.etag || primaryAfter.state.Revision != state.state.Revision {
		return false
	}
	mirrorAfter, err := m.destination.readCatalogState(ctx, m.copyPrefix)
	return err == nil && mirrorAfter.etag == mirror.etag && mirrorAfter.state.Revision == mirror.state.Revision &&
		r.lease.CheckpointFrontier() == f
}

func (s *s3ReadSource) compactExpiryRootInventory(ctx context.Context, prefix, current, pin string, requirePin bool) (foundPin, complete bool) {
	rootPrefix := catalogRoot + prefix + "/root/"
	objects, complete := compactExpiryInventoryPage(ctx, s.client, s.bucket, rootPrefix, s.timeout, 3)
	if !complete {
		return false, false
	}
	currentKey, pinKey := rootPrefix+current, rootPrefix+pin
	var foundCurrent bool
	var previous string
	for _, obj := range objects {
		key := aws.ToString(obj.Key)
		if key <= previous || key != currentKey && key != pinKey ||
			aws.ToString(obj.ETag) == "" || aws.ToInt64(obj.Size) <= 0 || aws.ToInt64(obj.Size) > maxInventoryBytes {
			return false, false
		}
		previous = key
		foundCurrent = foundCurrent || key == currentKey
		foundPin = foundPin || key == pinKey
	}
	return foundPin, foundCurrent && (!requirePin || foundPin)
}

func compactExpiryInventoryPage(ctx context.Context, client *s3.Client, bucket, prefix string, timeout time.Duration, limit int32) ([]types.Object, bool) {
	call, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := client.ListObjectsV2(call, &s3.ListObjectsV2Input{
		Bucket: &bucket, Prefix: &prefix, MaxKeys: &limit,
	})
	if err != nil || out.IsTruncated == nil || *out.IsTruncated || aws.ToString(out.NextContinuationToken) != "" ||
		len(out.CommonPrefixes) != 0 || len(out.Contents) > int(limit) ||
		out.KeyCount == nil || int(*out.KeyCount) != len(out.Contents) ||
		out.Prefix != nil && *out.Prefix != prefix ||
		aws.ToString(out.StartAfter) != "" || aws.ToString(out.ContinuationToken) != "" ||
		aws.ToString(out.Delimiter) != "" {
		return nil, false
	}
	return out.Contents, true
}
