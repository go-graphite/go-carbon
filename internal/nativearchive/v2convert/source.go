package v2convert

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"golang.org/x/sync/errgroup"
)

// ClassicClosed evaluates only closed rollup windows using the checkpoint policy.
const ClassicClosed = "classic-closed"

type File struct {
	Name   string
	SHA256 string
	Bytes  uint64
}

// Plan identifies one offline checkpoint and the exact names to materialize.
// Files is the immutable flat inventory certified by the checkpoint owner.
// Order is the asserted baseline in Stream. A native checkpoint does not
// retain the original admission order of each point.
type Plan struct {
	Version      int
	Group        v2part.Group
	Part         v2part.PartID
	Incarnation  v2part.PartID
	Stream       string
	Order        uint64
	Now          int64  // interpretation clock and rollup fence in Unix seconds
	RollupPolicy string // empty preserves occupied native slots
	Names        []string
	NameBytes    [][]byte `json:",omitempty"`
	Files        []File
}

func (p *Plan) validate(packed bool) error {
	if p.Version != 1 || p.Now <= 0 || p.Order == 0 || p.Part == (v2part.PartID{}) ||
		p.Incarnation == (v2part.PartID{}) || p.Group == "" || len(p.Group) > v2part.MaxNameBytes ||
		!utf8.ValidString(string(p.Group)) || p.Stream == "" || !utf8.ValidString(p.Stream) {
		return errors.New("invalid checkpoint plan version, clock or baseline identity")
	}
	switch p.RollupPolicy {
	case "":
	case ClassicClosed:
		if p.Now > math.MaxUint32 {
			return errors.New("rollup fence is outside the archive timestamp range")
		}
	default:
		return fmt.Errorf("unknown converter rollup policy %q", p.RollupPolicy)
	}
	names, err := exactNames(p.Names, p.NameBytes, packed)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return errors.New("checkpoint plan needs a selection of metric names")
	}
	p.Names = slices.Clone(names)
	slices.Sort(p.Names)
	for i, name := range p.Names {
		if name == "" || len(name) > v2part.MaxNameBytes || (!packed && !utf8.ValidString(name)) || (i > 0 && p.Names[i-1] == name) {
			return errors.New("invalid or duplicate metric name")
		}
	}
	p.Files = slices.Clone(p.Files)
	slices.SortFunc(p.Files, func(a, b File) int { return strings.Compare(a.Name, b.Name) })
	hasMarker, hasCurrent := false, false
	for i, file := range p.Files {
		data, err := hex.DecodeString(file.SHA256)
		if !filepath.IsLocal(file.Name) || filepath.Base(file.Name) != file.Name || file.Name == "." ||
			file.Name == "LOCK" || err != nil || len(data) != sha256.Size ||
			hex.EncodeToString(data) != file.SHA256 || (i > 0 && p.Files[i-1].Name == file.Name) {
			return errors.New("invalid or duplicate checkpoint file")
		}
		hasMarker = hasMarker || file.Name == "CHUNKSTORE"
		hasCurrent = hasCurrent || file.Name == "CURRENT"
	}
	if !hasMarker || !hasCurrent {
		return errors.New("checkpoint inventory requires CHUNKSTORE and CURRENT")
	}
	return nil
}

// checkpointInventory also records file identity and modification time to
// recheck the inputs after reading, without hashing the entire checkpoint twice.
func checkpointInventory(ctx context.Context, root *os.Root, files []File, before []os.FileInfo) ([]os.FileInfo, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	var infos []os.FileInfo
	if before == nil {
		infos = make([]os.FileInfo, 0, len(files))
	}
	n := 0
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("nonregular checkpoint entry %q", entry.Name())
		}
		if entry.Name() == "LOCK" {
			continue
		}
		if n >= len(files) || entry.Name() != files[n].Name || uint64(info.Size()) != files[n].Bytes {
			return nil, fmt.Errorf("unbound or changed checkpoint entry %q", entry.Name())
		}
		if before == nil {
			infos = append(infos, info)
		} else if !os.SameFile(info, before[n]) || !info.ModTime().Equal(before[n].ModTime()) {
			return nil, fmt.Errorf("checkpoint changed during conversion: %s", entry.Name())
		}
		n++
	}
	if n != len(files) {
		return nil, fmt.Errorf("checkpoint file missing: %s", files[n].Name)
	}
	return infos, nil
}

func verifyFiles(ctx context.Context, root *os.Root, files []File) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(min(16, runtime.GOMAXPROCS(0)))
	for _, file := range files {
		if ctx.Err() != nil {
			break
		}
		g.Go(func() error {
			size, digest, err := v2part.FingerprintFile(ctx, root, file.Name)
			if err != nil {
				return fmt.Errorf("checkpoint file %q: %w", file.Name, err)
			}
			if size != file.Bytes || hex.EncodeToString(digest[:]) != file.SHA256 {
				return fmt.Errorf("checkpoint checksum mismatch: %s", file.Name)
			}
			return nil
		})
	}
	return g.Wait()
}

func checkpointDigest(files []File) (v2part.Digest, error) {
	data, err := json.Marshal(files)
	if err != nil {
		return v2part.Digest{}, err
	}
	return sha256.Sum256(append([]byte("go-carbon-native-checkpoint-v1\x00"), data...)), nil
}

func openSource(dir string, now int64) (*chunkstore.TransferSource, error) {
	return chunkstore.OpenCheckpointSource(dir, chunkstore.TransferSourceOptions{
		Continuation: &whisperio.ContinuationCodec{},
		CacheBytes:   64 << 20,
		Now:          func() time.Time { return time.Unix(now, 0) },
	})
}
