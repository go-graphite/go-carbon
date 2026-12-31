package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const resizeMaxChunkBytes = 8 << 20

type resizeSelection struct {
	OldShards      int `json:"old_shards"`
	NewShards      int `json:"new_shards"`
	MoveOwnersFrom int `json:"move_owners_from,omitempty"`
}

func (s resizeSelection) moves(shard uint16) bool {
	owner := int(shard) % s.OldShards
	if s.OldShards == s.NewShards {
		return owner >= s.MoveOwnersFrom
	}
	return owner != int(shard)%s.NewShards
}

type resizePart struct {
	Owner           int          `json:"owner"`
	SHA256          string       `json:"sha256"`
	Group           v2part.Group `json:"group"`
	Partition       int64        `json:"partition"`
	Dictionary      uint64       `json:"dictionary_generation,omitempty"`
	Class           string       `json:"class"`
	Moved           []uint16     `json:"moved_vshards,omitempty"`
	Kept            []uint16     `json:"kept_vshards,omitempty"`
	Names           uint64       `json:"names"`
	SSTBytes        uint64       `json:"sst_bytes"`
	DescriptorBytes int          `json:"descriptor_bytes"`
}

func resizePlan(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("resize-plan", flag.ContinueOnError)
	core := flags.String("core", "", "core directory of a private offline checkpoint")
	oldShards := flags.Int("old-shards", 0, "source owner count")
	newShards := flags.Int("new-shards", 0, "destination owner count")
	moveOwnersFrom := flags.Int("move-owners-from", 0, "same-count split moves owners at or above this ordinal")
	chunkBytes := flags.Int("chunk-bytes", resizeMaxChunkBytes, "maximum bytes per JSON line, including newline")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *core == "" || flags.NArg() != 0 || *oldShards < 1 || *newShards < 1 || max(*oldShards, *newShards) > v2part.VirtualShards {
		return errors.New("resize-plan requires --core and valid --old-shards and --new-shards")
	}
	if *oldShards == *newShards {
		if *moveOwnersFrom < 1 || *moveOwnersFrom >= *oldShards {
			return errors.New("same-count resize requires --move-owners-from between 1 and old-shards minus 1")
		}
	} else if *moveOwnersFrom != 0 {
		return errors.New("--move-owners-from requires equal shard counts")
	}
	if *chunkBytes < 1024 || *chunkBytes > resizeMaxChunkBytes {
		return errors.New("--chunk-bytes must be between 1024 and 8388608")
	}
	// The planner reads both key generations and never resolves or installs IDs.
	previouslyEnabled := v2part.IDKeys.Swap(true)
	defer v2part.IDKeys.Store(previouslyEnabled)
	return writeResizePlan(context.Background(), out, *core, resizeSelection{*oldShards, *newShards, *moveOwnersFrom}, *chunkBytes)
}

func writeResizePlan(ctx context.Context, out io.Writer, core string, selection resizeSelection, chunkBytes int) error {
	nextOwner := filepath.Join(core, fmt.Sprintf("owner-%03d", selection.OldShards))
	if _, err := os.Stat(nextOwner); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return fmt.Errorf("source has more than %d owners", selection.OldShards)
	}
	header := struct {
		Version int `json:"version"`
		resizeSelection
	}{1, selection}
	if err := json.NewEncoder(out).Encode(header); err != nil {
		return err
	}
	const start, end = "{\"parts\":[", "]}\n"
	chunk := make([]byte, 0, min(chunkBytes, 64<<10))
	partCount, chunkCount := 0, 0
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		if _, err := out.Write(append(chunk, end...)); err != nil {
			return err
		}
		chunk = chunk[:0]
		chunkCount++
		return nil
	}
	for owner := range selection.OldShards {
		dir := filepath.Join(core, fmt.Sprintf("owner-%03d", owner))
		err := visitResizeParts(ctx, dir, owner, selection, func(part resizePart) error {
			record, err := json.Marshal(part)
			if err != nil {
				return err
			}
			if len(start)+len(record)+len(end) > chunkBytes {
				return fmt.Errorf("part %s exceeds chunk limit %d", part.SHA256, chunkBytes)
			}
			if len(chunk)+1+len(record)+len(end) > chunkBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			if len(chunk) == 0 {
				chunk = append(chunk, start...)
			} else {
				chunk = append(chunk, ',')
			}
			chunk = append(chunk, record...)
			partCount++
			return nil
		})
		if err != nil {
			return fmt.Errorf("owner %d: %w", owner, err)
		}
	}
	if partCount == 0 {
		return errors.New("checkpoint has no retained sealed parts")
	}
	if err := flush(); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Complete bool `json:"complete"`
		Parts    int  `json:"part_count"`
		Chunks   int  `json:"chunk_count"`
	}{true, partCount, chunkCount})
}

func visitResizeParts(ctx context.Context, dir string, owner int, selection resizeSelection, visit func(resizePart) error) (err error) {
	// Pebble acquires LOCK even with ReadOnly enabled. The caller supplies a
	// private, offline copy so neither the lock nor reads race source changes.
	db, err := pebble.Open(dir, &pebble.Options{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return v2core.VisitSealedParts(ctx, db, func(d *v2part.Descriptor, encoded []byte) error {
		digest := hex.EncodeToString(d.SHA256[:])
		path := filepath.Join(dir, "parts", digest+".sst")
		for _, file := range []struct {
			path string
			size uint64
		}{{path, d.Bytes}, {path + ".descriptor", uint64(len(encoded))}} {
			info, err := os.Stat(file.path)
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() || uint64(info.Size()) != file.size {
				return fmt.Errorf("invalid retained part file %s", file.path)
			}
		}

		shards := d.VShards
		if len(shards) == 0 && d.Scope.VShard != v2part.GroupVShard {
			shards = []uint16{d.Scope.VShard}
		}
		if len(shards) == 0 {
			// A legacy group descriptor's endpoints do not describe holes.
			err := v2part.ReadKeys(ctx, path, d, func(key v2part.Key) error {
				if len(shards) == 0 || shards[len(shards)-1] != key.VShard {
					shards = append(shards, key.VShard)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		part := resizePart{
			Owner: owner, SHA256: digest, Group: d.Scope.Group, Partition: d.Scope.Partition,
			Dictionary: d.DictGeneration, Names: d.Coverage.Names, SSTBytes: d.Bytes, DescriptorBytes: len(encoded),
		}
		for _, shard := range shards {
			if int(shard)%selection.OldShards != owner {
				return fmt.Errorf("part %s contains vshard %d outside source owner %d", digest, shard, owner)
			}
			if selection.moves(shard) {
				part.Moved = append(part.Moved, shard)
			} else {
				part.Kept = append(part.Kept, shard)
			}
		}
		switch {
		case len(part.Moved) == 0:
			part.Class = "fully_kept"
		case len(part.Kept) == 0:
			part.Class = "fully_moved"
		default:
			part.Class = "straddling"
		}
		return visit(part)
	})
}
