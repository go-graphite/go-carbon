package v2core

import (
	"errors"
	"runtime"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"golang.org/x/sync/errgroup"
)

// ensureHydrated gates discovery, publication, seals and background maintenance.
// Exact immutable reads validate their own rows. Recovery only reconstructs RAM;
// a kill can repeat it from parts.
func (o *coreOwner) ensureHydrated() error {
	o.hydrateOnce.Do(func() {
		if o.hydrate != nil {
			o.hydrateErr = o.hydrate()
			if o.hydrateErr != nil {
				o.failure.CompareAndSwap(nil, &coreFailure{err: o.hydrateErr})
			}
		}
		if o.hydrateErr == nil {
			o.hydrated.Store(true)
		}
	})
	return o.hydrateErr
}

// deferOwnerRollups checks only descriptor/namespace metadata. Copied, mixed
// name-keyed and legacy stores retain their eager validation/adoption path.
// ID-keyed owners reuse the existing dictionary when their first demand arrives.
// covered reports that the dictionary holds every name of the owner (no
// copied, legacy or name-keyed part), so discovery may list it from there.
func deferOwnerRollups(db *pebble.DB, dict *v2dict.Dict) (lazy, covered bool, err error) {
	if dict == nil {
		return false, false, nil
	}
	snap := db.NewSnapshot()
	defer snap.Close()
	copied, err := snapshotHasCopiedParts(snap)
	if err != nil || copied {
		return false, false, err
	}
	legacy, err := snapshotHasLegacyRows(snap)
	if err != nil || legacy {
		return false, false, err
	}
	it, err := snap.NewIter(&pebble.IterOptions{LowerBound: sealedPartPrefix, UpperBound: v2part.PrefixEnd(sealedPartPrefix)})
	if err != nil {
		return false, false, err
	}
	found, eligible := false, true
	for ok := it.First(); ok; ok = it.Next() {
		d, e := v2part.ParseDescriptor(it.Value())
		if e != nil {
			return false, false, errors.Join(e, it.Close())
		}
		found = true
		eligible = eligible && descriptorByID(d)
	}
	return found && eligible, eligible, errors.Join(it.Error(), it.Close())
}

// DiscoveryDictionary returns the store dictionary when it lists every name
// the owners hold, else nil (no dictionary, or an owner holds copied, legacy
// or name-keyed parts): then only the parts can list the names. A dictionary
// name reaches the log before any L0 run carries its points. The dictionary
// is synced before a seal publishes its ID, and the name is deleted once its
// expiry is durable (dictDeleteExpired, recover).
func (e *coreEngine) DiscoveryDictionary() *v2dict.Dict {
	for _, o := range e.owners {
		if o == nil || !o.dictCovered {
			return nil
		}
	}
	return e.identities.partDict()
}

// ReconcileDictionary makes the dictionary the liveness authority of a store
// written before it was (restart version 3 never deleted an expired name):
// every owner hydrates, and recovery deletes the entries of the names whose
// parts record their expiry (reconcileExpired); then the deletes are synced.
// After a kill it reruns: deleted entries are skipped. ID-keyed parts could
// not move before (errIDKeyedMove), so no moved-out name is live.
func (e *coreEngine) ReconcileDictionary() error {
	d := e.DiscoveryDictionary()
	if d == nil {
		return nil
	}
	var g errgroup.Group
	g.SetLimit(runtime.GOMAXPROCS(0))
	for _, o := range e.owners {
		g.Go(o.ensureHydrated)
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return d.Sync()
}

// hydrateForMaintenance admits one background recovery per engine. Busy owners
// retry on their next maintenance tick; request, publication and seal fences do
// not queue behind unrelated background owners.
func (o *coreOwner) hydrateForMaintenance() (bool, error) {
	if gate := o.backgroundHydration; gate != nil {
		if !gate.TryLock() {
			return false, nil
		}
		defer gate.Unlock()
	}
	return true, o.ensureHydrated()
}
