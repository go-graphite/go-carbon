package recovery

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const retiringManifestName = ".retiring-points.json"

type retirementRecord struct {
	Store             string
	Device, Inode     uint64
	Cache, WAL, Index string
	Tails             []string
}

// RetirePersisted records exactly which sources are redundant after syncing
// their points to the shared store. Capture-owned tails retire separately.
func (b *Bundle) RetirePersisted(storeRoot string, tails []string) error {
	store, device, inode, err := rootIdentity(storeRoot)
	if err != nil {
		return err
	}
	record := retirementRecord{
		Store: store, Device: device, Inode: inode,
		Cache: b.manifest.Cache.Name, WAL: b.manifest.WAL.Name, Index: b.manifest.Index.Name,
		Tails: tails,
	}
	if err := record.validate(); err != nil {
		return err
	}
	if err := publishRecord(b.dir, retiringManifestName, record); err != nil {
		return err
	}
	return record.remove(b.dir)
}

// FinishRetirement completes any interrupted deletion before startup opens
// a checkpoint, starts capture, or chooses an input replay order.
func FinishRetirement(dir, storeRoot string) error {
	return finishRetirement(dir, storeRoot, syncDirectory)
}

func finishRetirement(dir, storeRoot string, syncRecord func(string) error) error {
	data, err := os.ReadFile(filepath.Join(dir, retiringManifestName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var record retirementRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return err
	}
	if err := record.validate(); err != nil {
		return err
	}
	if storeRoot == "" {
		return errors.New("checkpoint retirement requires its shared store")
	}
	store, device, inode, err := rootIdentity(storeRoot)
	if err != nil {
		return err
	}
	if store != record.Store || device != record.Device || inode != record.Inode {
		return fmt.Errorf("checkpoint retirement store changed: saved path=%q device=%d inode=%d; current path=%q device=%d inode=%d", record.Store, record.Device, record.Inode, store, device, inode)
	}
	// A process may have crashed after renaming the record but before
	// syncing the directory. Make the visible record durable before unlink.
	if err := syncRecord(dir); err != nil {
		return err
	}
	return record.remove(dir)
}

func (r retirementRecord) validate() error {
	if !validFilename(r.Cache, CacheName(CacheFormat(r.Cache), "")) ||
		!validFilename(r.WAL, InputName(InputFormat(r.WAL), "")) ||
		!validFilename(r.Index, ".pending-index-") {
		return errors.New("invalid checkpoint retirement record")
	}
	for _, name := range r.Tails {
		if filepath.Base(name) != name || !IsGenerationTail(name, r.WAL) {
			return fmt.Errorf("invalid checkpoint retirement tail %q", name)
		}
	}
	return nil
}

func (r retirementRecord) remove(dir string) error {
	for _, name := range []string{r.Cache, r.WAL, r.Index} {
		if err := removeRecoveryFile(dir, name); err != nil {
			return err
		}
	}
	for _, name := range r.Tails {
		if err := removeRecoveryFile(dir, name); err != nil {
			return err
		}
	}
	if err := removeRecoveryFile(dir, ArrivalPath(r.Cache)); err != nil {
		return err
	}
	// The manifest still identifies the generation for active capture. Once
	// these unlinks are durable, startup can safely forget the retirement.
	if err := syncDirectory(dir); err != nil {
		return err
	}
	if err := removeRecoveryFile(dir, retiringManifestName); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func removeRecoveryFile(dir, name string) error {
	err := os.Remove(filepath.Join(dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
