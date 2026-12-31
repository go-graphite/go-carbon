package prompart

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const floatExpiryFile = "expired"
const floatExpiryMagic = "GCPEXPR1"

var errFloatExpiry = errors.New("invalid Prometheus expiry record")

// FloatGeneration identifies the immutable manifest that owns a native part.
type FloatGeneration struct {
	First, Last uint64
	Archive     bool
}

// FloatExpiry identifies a whole sealed part. Head blocks are never candidates.
type FloatExpiry struct {
	ID     v2part.PartID
	Digest v2part.Digest
}

// PlanFloatExpiry copies identities out of one pinned inventory. Use the
// exclusive source bound so all shards of an archived day expire together.
func (r *Reader) PlanFloatExpiry(now time.Time, retention func(string) time.Duration) (map[FloatGeneration][]FloatExpiry, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[FloatGeneration][]FloatExpiry)
	cutoffs := make(map[string]time.Time)
	for _, block := range r.snapshotBlocks()[:r.floatSealed] {
		if block.uploaded {
			continue // Backfills have independent inventories and lifetimes.
		}
		// seal computes the identity on the copy, leaving pinned readers immutable.
		d := block.parts[0].desc
		cutoff, ok := cutoffs[d.Tenant]
		if !ok {
			if keep := retention(d.Tenant); keep > 0 {
				cutoff = now.Add(-keep)
			}
			cutoffs[d.Tenant] = cutoff
		}
		// Mimir converts the exclusive block maximum to Unix seconds
		// before applying the strict wall-clock cutoff.
		if cutoff.IsZero() || !time.Unix(d.SourceBounds.MaxTime/1000, 0).Before(cutoff) {
			continue
		}
		raw, err := d.seal()
		if err != nil {
			return nil, err
		}
		generation := FloatGeneration{First: d.Source.MinOrder, Last: d.Source.MaxOrder, Archive: d.Source.Stream == floatArchiveStream}
		result[generation] = append(result[generation], FloatExpiry{ID: d.Part, Digest: sha256.Sum256(raw)})
	}
	return result, nil
}

// WithoutExpiredFloatParts keeps an archive input view in sync with the reader.
// The reader owns the blocks and closes them after its pinned readers drain.
func (s FloatSeal) WithoutExpiredFloatParts(expired map[v2part.PartID]struct{}) FloatSeal {
	s.blocks = slices.DeleteFunc(slices.Clone(s.blocks), func(block sealedBlock) bool {
		_, dropped := expired[block.parts[0].desc.Part]
		return dropped
	})
	return s
}

// ExpireFloatParts publishes only durable expiries. Acquiring the inventory
// lock waits for queries that still hold the previous view, including lazy
// reads that may not yet have opened the files.
func (r *Reader) ExpireFloatParts(expired map[v2part.PartID]struct{}) error {
	return r.expireFloatParts(func(block sealedBlock) bool {
		_, dropped := expired[block.parts[0].desc.Part]
		return dropped
	})
}

func (r *Reader) expireFloatParts(drop func(sealedBlock) bool) error {
	r.lockInventory()
	var retired []sealedBlock
	kept := r.blocks[:0]
	for i, block := range r.blocks {
		if i >= r.floatSealed {
			kept = append(kept, r.blocks[i:]...)
			break
		}
		if !drop(block) {
			kept = append(kept, block)
			continue
		}
		retired = append(retired, block)
	}
	var archived int
	for _, block := range retired {
		if block.parts[0].desc.Source.Stream == floatArchiveStream {
			archived++
		}
	}
	clear(r.blocks[len(kept):])
	r.blocks = kept
	r.floatSealed -= len(retired)
	r.floatArchived -= archived
	if r.caches != nil {
		r.caches.expireFloatParts(retired)
	}
	if len(retired) != 0 {
		r.activeRetireVersion++
	}
	r.unlockInventory()

	var err error
	for _, block := range retired {
		err = errors.Join(err, block.close())
	}
	return err
}

func (c *readCaches) expireFloatParts(retired []sealedBlock) {
	data := make(map[v2part.Digest]bool, len(retired))
	indexes := make(map[any]bool, len(retired))
	for _, block := range retired {
		part := &block.parts[0]
		data[part.desc.Files[0].SHA256] = true
		if part.floatLazy != nil && part.floatLazy.opened != nil {
			part = part.floatLazy.opened
		}
		if part.index != nil {
			indexes[part.index] = true
		}
	}
	postings := func(key postingsKey) bool { return indexes[key.part] }
	frames := func(key blockKey) bool { return data[key.data] }
	c.postings.removeMatching(postings)
	c.blocks.removeMatching(frames)
	if c.local != nil {
		for i := range c.local.postings {
			c.local.postings[i].removeMatching(postings)
		}
		for i := range c.local.blocks {
			c.local.blocks[i].removeMatching(frames)
		}
	}
}

// ExpiredFloatParts is the validated set of payloads a committed record can
// reclaim. The original manifest and the journal checkpoint chain stay intact.
type ExpiredFloatParts struct {
	names map[string]struct{}
}

func (e ExpiredFloatParts) Empty() bool { return len(e.names) == 0 }

func readFloatExpiry(root *os.Root, manifest floatSealManifest, digest v2part.Digest) (ExpiredFloatParts, error) {
	f, err := root.Open(floatExpiryFile)
	if err != nil {
		return ExpiredFloatParts{}, err
	}
	const header = len(floatExpiryMagic) + sha256.Size
	const overhead = header + sha256.Size
	raw, err := io.ReadAll(io.LimitReader(f, int64(overhead+sha256.Size*len(manifest.Parts)+1)))
	if err = errors.Join(err, f.Close()); err != nil {
		return ExpiredFloatParts{}, err
	}
	if len(raw) <= overhead || (len(raw)-overhead)%sha256.Size != 0 ||
		!bytes.Equal(raw[:len(floatExpiryMagic)], []byte(floatExpiryMagic)) ||
		!bytes.Equal(raw[len(floatExpiryMagic):header], digest[:]) {
		return ExpiredFloatParts{}, errFloatExpiry
	}
	body := raw[:len(raw)-sha256.Size]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], raw[len(body):]) {
		return ExpiredFloatParts{}, errFloatExpiry
	}
	known := make(map[string]bool, len(manifest.Parts))
	for _, name := range manifest.Parts {
		known[name] = true
	}
	expired := ExpiredFloatParts{names: make(map[string]struct{})}
	for part := range slices.Chunk(body[header:], sha256.Size) {
		name := hex.EncodeToString(part)
		if !known[name] {
			return ExpiredFloatParts{}, errFloatExpiry
		}
		delete(known, name)
		expired.names[name] = struct{}{}
	}
	return expired, nil
}

func inspectFloatExpiry(root *os.Root, entries []fs.DirEntry, m floatSealManifest, digest v2part.Digest) (ExpiredFloatParts, error) {
	find := func(name string) bool {
		_, ok := slices.BinarySearchFunc(entries, name, func(entry fs.DirEntry, name string) int {
			return cmp.Compare(entry.Name(), name)
		})
		return ok
	}
	if !find(floatExpiryFile) && !find(floatExpiryFile+".tmp") {
		if len(entries) != len(m.Parts)+1 {
			return ExpiredFloatParts{}, errors.New("Prometheus seal manifest differs from its directory")
		}
		return ExpiredFloatParts{}, nil
	}
	var expired ExpiredFloatParts
	if find(floatExpiryFile) {
		var err error
		expired, err = readFloatExpiry(root, m, digest)
		if err != nil {
			return ExpiredFloatParts{}, err
		}
	}
	known := make(map[string]bool, len(m.Parts))
	for _, name := range m.Parts {
		known[name] = true
	}
	for _, entry := range entries {
		switch name := entry.Name(); name {
		case floatManifest, floatExpiryFile, floatExpiryFile + ".tmp":
		default:
			if !known[name] {
				return ExpiredFloatParts{}, fmt.Errorf("unexpected Prometheus part %q", name)
			}
		}
	}
	return expired, nil
}

// CommitFloatExpiry adds to a generation's checksum-bound retirement record.
// A rename with an uncertain directory sync must be reconciled on restart
// before the owner can expire or compact those generations again.
func CommitFloatExpiry(dir string, id v2part.PartID, generation FloatGeneration, parts []FloatExpiry, stage func(string)) (ExpiredFloatParts, bool, error) {
	if len(parts) == 0 {
		return ExpiredFloatParts{}, false, errFloatExpiry
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return ExpiredFloatParts{}, false, err
	}
	defer root.Close()
	stream := floatIntakeStream
	if generation.Archive {
		stream = floatArchiveStream
	}
	m, digest, err := readFloatSealManifest(root, id, generation.First, generation.Last, stream)
	if err != nil {
		return ExpiredFloatParts{}, false, err
	}
	expired, err := readFloatExpiry(root, m, digest)
	if errors.Is(err, os.ErrNotExist) {
		expired.names = make(map[string]struct{})
	} else if err != nil {
		return ExpiredFloatParts{}, false, err
	}
	for _, part := range parts {
		if name := hex.EncodeToString(part.Digest[:]); slices.Contains(m.Parts, name) {
			expired.names[name] = struct{}{}
		} else {
			return ExpiredFloatParts{}, false, errFloatExpiry
		}
	}
	raw := append([]byte(floatExpiryMagic), digest[:]...)
	for _, name := range m.Parts {
		if _, ok := expired.names[name]; ok {
			raw, _ = hex.AppendDecode(raw, []byte(name))
		}
	}
	sum := sha256.Sum256(raw)
	raw = append(raw, sum[:]...)

	temp := floatExpiryFile + ".tmp"
	if err := root.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return ExpiredFloatParts{}, false, err
	}
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return ExpiredFloatParts{}, false, err
	}
	if _, err = f.Write(raw); err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return ExpiredFloatParts{}, false, err
	}
	if stage != nil {
		stage("staged")
	}
	if err := root.Rename(temp, floatExpiryFile); err != nil {
		return ExpiredFloatParts{}, false, err
	}
	if err := syncDirectory(root); err != nil {
		return ExpiredFloatParts{}, true, err
	}
	if stage != nil {
		stage("committed")
	}
	return expired, false, nil
}

// Reclaim removes only payloads named by a validated expiry record.
func (e ExpiredFloatParts) Reclaim(dir, indexes string) error {
	if e.Empty() {
		return nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	var indexRoot *os.Root
	if indexes != "" {
		if indexRoot, err = os.OpenRoot(indexes); err == nil {
			defer indexRoot.Close()
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	// Startup can observe a renamed marker whose directory sync was
	// interrupted by a process crash. Make it durable before any unlink.
	var markerSynced, removedPart, removedIndex bool
	syncMarker := func() error {
		if markerSynced {
			return nil
		}
		if err := syncDirectory(root); err != nil {
			return err
		}
		markerSynced = true
		return nil
	}
	for name := range e.names {
		if _, err := root.Lstat(name); err == nil {
			if err := syncMarker(); err != nil {
				return err
			}
			if err := root.RemoveAll(name); err != nil {
				return err
			}
			removedPart = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if indexRoot != nil {
			index := name + ".mmap"
			if _, err := indexRoot.Lstat(index); err == nil {
				if err := syncMarker(); err != nil {
					return err
				}
				if err := indexRoot.Remove(index); err != nil {
					return err
				}
				removedIndex = true
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}

	err = nil
	if removedPart {
		err = syncDirectory(root)
	}
	if removedIndex {
		err = errors.Join(err, syncDirectory(indexRoot))
	}
	return err
}
