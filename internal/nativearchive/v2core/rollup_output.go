package v2core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/internal/hostcapacity"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var rollupStage = filepath.Join(rollupDir, ".stage")

const rollupChunkRows = 64 << 10

type rollupJob struct {
	partition int64
	cells     []plannedRollupCell
}

func partitionRollups(byName [][]plannedRollupCell) []rollupJob {
	months := make(map[int64][]plannedRollupCell)
	for _, cells := range byName {
		for _, cell := range cells {
			month := v2part.MonthPartition(cell.Time)
			months[month] = append(months[month], cell)
		}
	}
	var jobs []rollupJob
	for _, month := range slices.Sorted(maps.Keys(months)) {
		cells := months[month]
		slices.SortFunc(cells, func(a, b plannedRollupCell) int {
			if c := cmp.Compare(a.ID, b.ID); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Archive, b.Archive); c != 0 {
				return c
			}
			return cmp.Compare(a.slot, b.slot)
		})
		for chunk := range slices.Chunk(cells, rollupChunkRows) {
			jobs = append(jobs, rollupJob{month, chunk})
		}
	}
	return jobs
}

func stageRollupFile(index int) string {
	return filepath.Join(rollupStage, fmt.Sprintf("%06d.sst", index))
}

func (e *Engine) prepareRollupDirectory() error {
	err := e.root.Mkdir(rollupDir, 0700)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := e.root.Lstat(rollupDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("native rollups path must be a directory")
	}
	if e.meta.Rollups == nil {
		return syncL0Dir(ownerL0FS{e.root}, firstOwner)
	}
	return nil
}

// As in compaction, a durable staging inode is proof of ownership of an
// uncommitted digest link. Never remove an unbound file without that proof.
func (e *Engine) clearRollupStage(ctx context.Context) error {
	info, err := e.root.Lstat(rollupStage)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("invalid native rollup stage directory")
	}
	dir, err := e.root.Open(rollupStage)
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return errors.New("invalid native rollup stage file")
		}
		stage := filepath.Join(rollupStage, entry.Name())
		_, digest, err := v2part.FingerprintFile(ctx, e.root, stage)
		if err != nil {
			return err
		}
		file := retiredFile{retiredRollup, partDigest(digest)}
		path := file.path()
		if _, live := e.files[path]; live || e.retired[file] != 0 {
			continue
		}
		published, err := e.root.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		staged, err := e.root.Lstat(stage)
		if err != nil {
			return err
		}
		if os.SameFile(staged, published) {
			if err := e.root.Remove(path); err != nil {
				return err
			}
		}
	}
	// The removals must survive before their ownership proofs are dropped.
	if err := syncL0Dir(ownerL0FS{e.root}, rollupDir); err != nil {
		return err
	}
	return e.removeRollupStage()
}

func (e *Engine) removeRollupStage() error {
	if err := e.root.RemoveAll(rollupStage); err != nil {
		return err
	}
	return syncL0Dir(ownerL0FS{e.root}, rollupDir)
}

func (e *Engine) stageRollupChunks(ctx context.Context, opts maintenanceOptions, checkpoint rollupCheckpoint, jobs []rollupJob, stats *rollupWorkerStats) ([]rollupChunk, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	if err := e.root.Mkdir(rollupStage, 0700); err != nil {
		return nil, err
	}
	free, _, err := hostcapacity.DiskSpace(e.path)
	if err != nil {
		return nil, err
	}
	limit := min(opts.MaxPartBytes, free/4/uint64(opts.Rollup.Workers))
	if len(jobs) > maxParts-checkpoint.Chunks || limit == 0 {
		return nil, v2part.ErrPartLimit
	}
	gen := checkpoint.generation()
	chunks := make([]rollupChunk, len(jobs))
	if err := runRollupWorkers(ctx, opts.Rollup.Workers, len(jobs), stats, func(ctx context.Context, _, i int) error {
		c := &chunks[i]
		c.cursor, c.index = checkpoint.Cursor, uint32(i)
		var err error
		c.desc, err = e.writeRollupChunk(ctx, jobs[i], i, gen, c.cursor, limit)
		return err
	}); err != nil {
		return nil, err
	}
	if err := opts.reach(rollupChunksWritten); err != nil {
		return nil, err
	}
	for i := range chunks {
		f, err := e.root.OpenFile(stageRollupFile(i), os.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			return nil, err
		}
	}
	if err := syncL0Dir(ownerL0FS{e.root}, rollupStage); err != nil {
		return nil, err
	}
	if err := syncL0Dir(ownerL0FS{e.root}, rollupDir); err != nil {
		return nil, err
	}
	if err := opts.reach(rollupChunksSynced); err != nil {
		return nil, err
	}
	for i, c := range chunks {
		// Stage and final paths are on the same filesystem and the owner
		// lock excludes another publisher.
		if err := e.root.Link(stageRollupFile(i), c.file().path()); err != nil {
			return nil, err
		}
	}
	if err := syncL0Dir(ownerL0FS{e.root}, rollupDir); err != nil {
		return nil, err
	}
	return chunks, opts.reach(rollupDirectorySynced)
}

func (e *Engine) writeRollupChunk(ctx context.Context, job rollupJob, index int, gen v2part.Digest, cursor uint64, limit uint64) (v2part.Descriptor, error) {
	group := e.packed.header.Group
	partID := rollupPartID(gen, cursor, uint32(index))
	d := v2part.Descriptor{
		Version: v2part.IDFileVersion, KeyVersion: v2part.IDKeyVersion, Encoding: v2part.DenseEncoding,
		Scope:            v2part.Scope{Group: group, VShard: v2part.GroupVShard, Partition: job.partition, Part: partID},
		Source:           v2part.Provenance{Incarnation: v2part.PartID(gen[:16]), Stream: "classic-closed", MinOrder: 1, MaxOrder: 1},
		DictionarySHA256: e.packed.header.DictionarySHA256,
	}
	d.Coverage.MinTime, d.Coverage.MaxTime = job.cells[0].Time, job.cells[0].Time
	policies := make(map[archiveDefinition]bool)
	for _, c := range job.cells {
		d.Coverage.MinTime = min(d.Coverage.MinTime, c.Time)
		d.Coverage.MaxTime = max(d.Coverage.MaxTime, c.Time)
		_, shard, _ := UnpackID(c.ID)
		if n := len(d.VShards); n == 0 || d.VShards[n-1] != shard {
			d.VShards = append(d.VShards, shard)
		}
		p := e.packed.byID[c.ID]
		key := archiveDefinition{c.Archive, p.definitionDigest}
		if !policies[key] {
			policies[key] = true
			d.Coverage.Policies = append(d.Coverage.Policies, v2part.ArchivePolicy{Archive: c.Archive, Digest: p.definitionDigest, Definition: p.definition})
		}
	}
	return v2part.StageDenseArchive(ctx, e.root, stageRollupFile(index), d, limit, func(visit func(v2part.ArchiveRow) error) error {
		var value [26]byte
		for _, c := range job.cells {
			_, shard, local := UnpackID(c.ID)
			key, err := partsformat.Encode(v2part.Key{
				Group: group, VShard: shard, Partition: job.partition, Part: partID,
				ByID: true, Local: local, Archive: c.Archive, BlockStart: c.slot,
			})
			if err != nil {
				return err
			}
			sealrollup.PutRecord(&value, c.Sample, 1, false)
			if err := visit(v2part.ArchiveRow{Row: v2part.Row{Key: key, Value: value[:]}}); err != nil {
				return err
			}
		}
		return nil
	})
}
