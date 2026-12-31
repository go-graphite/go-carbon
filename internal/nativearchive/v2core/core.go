package v2core

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

const (
	firstOwner                = v2root.NativeCatalogDir
	stagePrefix               = ".owner-stage-"
	catalogVersion            = 1
	packedCatalogVersion      = 2
	pendingCatalogVersion     = 3
	maintenanceCatalogVersion = 4
	rollupCatalogVersion      = 5
	maxParts                  = 1 << 20
)

// Keep the predecessor's digest-keyed descriptor bindings. Its frontier and
// absolute directory hint are irrelevant to the offline archive reader.
var (
	partPrefix = []byte{255, 'V', '2', 'P', 0}
	catalogKey = []byte{255, 'V', '2', 'O', 0}
)

type nameID struct {
	Group v2part.Group
	Shard uint16
	ID    uint32
}

type nameBinding struct {
	nameID
	Name string
}

type catalog struct {
	Version int
	Names   []nameBinding `json:",omitempty"`
	Packed  *packedHeader `json:",omitempty"`
	Pending []l0Segment   `json:",omitempty"`
	Rollups *rollupState  `json:",omitempty"`
}

type part struct {
	info PartInfo
	raw  []byte
	pin  *v2part.PinnedPart
}

func partFilename(d v2part.Descriptor) string {
	return hex.EncodeToString(d.SHA256[:]) + ".sst"
}

func ownerDirectory(name string) bool {
	if len(name) < len(firstOwner) || name[:6] != "owner-" {
		return false
	}
	n, err := strconv.ParseUint(name[6:], 10, 32)
	return err == nil && fmt.Sprintf("owner-%03d", n) == name
}

func (e *Engine) load(ctx context.Context, root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	if err = errors.Join(err, dir.Close()); err != nil {
		return err
	}
	slices.SortFunc(entries, func(a, b os.DirEntry) int {
		return strings.Compare(a.Name(), b.Name())
	})
	ownerCount := 0
	for _, entry := range entries {
		if !ownerDirectory(entry.Name()) {
			continue
		}
		if !entry.IsDir() {
			return fmt.Errorf("invalid owner directory %q", entry.Name())
		}
		ownerCount++
		if e.packed != nil {
			return errors.New("packed catalog requires one owner directory")
		}
		if err := e.loadOwner(ctx, root, entry.Name()); err != nil {
			return fmt.Errorf("open %s: %w", entry.Name(), err)
		}
	}
	if e.packed != nil && ownerCount != 1 {
		return errors.New("packed catalog requires one owner directory")
	}
	if len(e.parts) == 0 {
		return ErrNoCatalog
	}
	if len(e.meta.Pending) > 0 {
		return e.loadL0(ctx, root, e.catalogOwner)
	}
	return nil
}

func (e *Engine) loadOwner(ctx context.Context, root *os.Root, name string) (err error) {
	// Pebble opens the metadata files below the offline owner directory. The
	// SST path is resolved from the verified binding through the scoped root.
	path := filepath.Join(root.Name(), name)
	db, err := pebble.Open(path, &pebble.Options{
		FS: readOnlyCatalogFS{vfs.Default}, ReadOnly: true, ErrorIfNotExists: true,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	meta, closer, err := db.Get(catalogKey)
	if err == nil {
		var c catalog
		if err := errors.Join(json.Unmarshal(meta, &c), closer.Close()); err != nil {
			return err
		}
		if c.Version < rollupCatalogVersion && c.Rollups != nil {
			return errors.New("rollups require an extended native catalog")
		}
		switch {
		case c.Version == catalogVersion && c.Packed == nil && len(c.Pending) == 0:
			if err := e.addNames(c.Names); err != nil {
				return err
			}
		case c.Packed != nil && len(c.Names) == 0 &&
			(c.Version == packedCatalogVersion && len(c.Pending) == 0 ||
				c.Version == pendingCatalogVersion && len(c.Pending) > 0 && len(c.Pending) <= maxL0Segments ||
				(c.Version == maintenanceCatalogVersion || c.Version == rollupCatalogVersion) && len(c.Pending) <= maxL0Segments):
			e.catalogOwner, e.meta = name, c
			if c.Version >= maintenanceCatalogVersion {
				if err := e.loadRetirement(db); err != nil {
					return err
				}
			}
			e.packed, err = readPackedCatalog(ctx, db, *c.Packed)
			if err != nil {
				return err
			}
			if c.Version == rollupCatalogVersion {
				if err := e.loadRollups(ctx, db); err != nil {
					return err
				}
			}
		default:
			return errors.New("unsupported native catalog version or key policy")
		}
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return err
	}
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: partPrefix, UpperBound: []byte{255, 'V', '2', 'P', 1}})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(e.parts) == maxParts {
			return errors.New("native catalog part limit reached")
		}
		raw, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		d, err := v2part.ParseDescriptor(raw)
		if err != nil {
			return err
		}
		if err := e.packed.checkDescriptor(d); err != nil {
			return err
		}
		key := it.Key()
		if len(key) != len(partPrefix)+len(d.SHA256) || !bytes.Equal(key[len(partPrefix):], d.SHA256[:]) {
			return errors.New("sealed descriptor binding mismatch")
		}
		if _, exists := e.byScope[d.Scope]; exists {
			return errors.New("duplicate native part scope")
		}
		descriptor, err := d.Digest()
		if err != nil {
			return err
		}
		filename := filepath.Join(name, "parts", partFilename(d))
		// The catalog is authoritative even when a predecessor sidecar is
		// missing or torn. Only the exact bound SST may be opened.
		pin, err := v2part.Pin(ctx, root, filename, d)
		if err != nil {
			return fmt.Errorf("pin %s: %w", filename, err)
		}
		e.byScope[d.Scope] = len(e.parts)
		e.files[filename] = struct{}{}
		e.parts = append(e.parts, part{
			info: PartInfo{Name: filename, Encoding: d.Encoding, Source: d.Source, Descriptor: descriptor, Header: pin.Header()},
			raw:  bytes.Clone(raw),
			pin:  pin,
		})
	}
	return it.Error()
}
