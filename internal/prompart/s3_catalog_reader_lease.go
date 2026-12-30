package prompart

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"
)

type catalogReadLease struct {
	start time.Time
	clock time.Duration
}

func (l *catalogReadLease) remaining() time.Duration {
	now := intakeProofClock()
	if now == 0 || now < l.clock {
		return 0
	}
	return catalogReadLeaseTTL - max(time.Since(l.start), now-l.clock) - time.Second
}

type catalogReadLeaseKey struct{}

func (l *catalogReadLease) readContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithValue(ctx, catalogReadLeaseKey{}, l), l.remaining())
}

func (r *Reader) setCatalogCoverageError(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.catalogCoverageErr = err
}

// Keep one durable hold per reader and exact snapshot. A swap renews the new
// snapshot and leaves the previous hold intact through its full lease and
// grace, including when a reader stops without releasing anything.
func (d *s3PublicationDiscovery) pinCatalogSnapshot(ctx context.Context, current committedCatalog, mounts []catalogMount,
	receipt catalogStateReceipt,
) (*catalogReadLease, error) {
	c := d.catalog
	if receipt.clock == 0 {
		return nil, errors.New("managed catalog readers require a suspend-aware clock")
	}
	if receipt.etag == "" {
		return nil, ErrS3CatalogCoverage
	}
	if err := d.source.verifyCatalogFloor(ctx, c.prefix, receipt.state, current.root); err != nil {
		return nil, err
	}
	if err := d.source.catalogStillCurrent(ctx, c.prefix, current); err != nil {
		return nil, err
	}
	held := make(map[string]struct{})
	maps.Copy(held, c.static)
	held[catalogRoot+c.prefix+"/root/"+current.pointer.Root] = struct{}{}
	for _, mount := range mounts {
		if mount.generation.Manifest == "" {
			held[mount.key] = struct{}{} // Loose commit slot.
		}
		if err := holdCatalogPublication(held, mount.key, mount.pin, mount.blocks); err != nil {
			return nil, err
		}
	}
	keys := slices.Sorted(maps.Keys(held))
	keyBytes, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	if c.readerID == "" {
		c.readerID = "reader-" + rand.Text()
	}
	digest := sha256.Sum256(keyBytes)
	name := c.readerID + "-" + hex.EncodeToString(digest[:])
	hold := catalogHold{Kind: catalogHoldReader, Keys: keys,
		Until: receipt.now.Add(catalogReadLeaseTTL + intakeRetentionMinimumGrace + max(d.source.timeout, intakeLeaseSafe/2))}
	if err := d.source.installCatalogHold(ctx, c.prefix, current.root.Seals, name, hold, receipt); err != nil {
		return nil, err
	}
	return &catalogReadLease{start: receipt.start, clock: receipt.clock}, nil
}
