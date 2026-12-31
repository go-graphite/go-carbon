package v2core

// Immutable-part transport boundary. A format owner supplies a coherent,
// retained inventory so exports never walk a live database.
import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// SnapshotPart identifies an immutable file by its complete encoded bytes.
// Path is local input only and is removed from the published snapshot.
type SnapshotPart struct {
	ID         string
	Bytes      int64
	SHA256     string
	Path       string          `json:",omitempty"`
	Dictionary *MoveDictionary `json:",omitempty"`
}

// PartSnapshot is a file inventory, not an installed or READY certificate.
// Metadata files (catalogue, policies, tombstones, frontiers) must be included
// by the format owner in the same coherent inventory as the data files.
type PartSnapshot struct {
	Version int
	Parts   []SnapshotPart
	// Epoch opts a complete, fenced export into coverage activation.
	Epoch uint64 `json:",omitempty"`
}

// PartSnapshotReader is implemented by the format's retained snapshot reader.
// Its file set and bytes must remain immutable until LinkPartSnapshot returns.
// The caller must release the reader's lease after this call, including errors.
type PartSnapshotReader interface {
	ReadPartFiles(context.Context) ([]SnapshotPart, error)
}

// Validate rejects ambiguous identities and all receiver-controlled paths.
func (s PartSnapshot) Validate() error {
	if s.Version != 1 {
		return errors.New("invalid part snapshot version")
	}
	seen := make(map[string]bool, len(s.Parts))
	for _, p := range s.Parts {
		if !p.Valid() || seen[p.ID] {
			return errors.New("invalid or duplicate immutable part")
		}
		seen[p.ID] = true
	}
	return nil
}

// Valid checks the wire identity and size of one immutable file.
func (p SnapshotPart) Valid() bool {
	if len(p.ID) != 2*sha256.Size || p.ID != p.SHA256 || p.Bytes < 0 || p.Bytes > 1<<40 || p.Path != "" {
		return false
	}
	for i := range len(p.ID) {
		c := p.ID[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// WritePartSnapshot writes the canonical JSON envelope without a second copy
// of the inventory in memory.
func WritePartSnapshot(dst io.Writer, s PartSnapshot) error {
	if s.Parts == nil {
		b, err := json.Marshal(s)
		if err != nil {
			return err
		}
		_, err = dst.Write(b)
		return err
	}
	w := bufio.NewWriter(dst)
	if _, err := fmt.Fprintf(w, "{\"Version\":%d,\"Parts\":[", s.Version); err != nil {
		return err
	}
	for i, p := range s.Parts {
		if i > 0 {
			if err := w.WriteByte(','); err != nil {
				return err
			}
		}
		b, err := json.Marshal(p)
		if err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
	}
	if err := w.WriteByte(']'); err != nil {
		return err
	}
	if s.Epoch != 0 {
		if _, err := fmt.Fprintf(w, ",\"Epoch\":%d", s.Epoch); err != nil {
			return err
		}
	}
	if err := w.WriteByte('}'); err != nil {
		return err
	}
	return w.Flush()
}

// Digest returns the manifest identity used in move activation receipts.
func (s PartSnapshot) Digest() ([sha256.Size]byte, error) {
	h := sha256.New()
	if err := WritePartSnapshot(h, s); err != nil {
		return [sha256.Size]byte{}, err
	}
	var digest [sha256.Size]byte
	h.Sum(digest[:0])
	return digest, nil
}

// LinkPartSnapshot pins whole files with hard links, hashes encoded bytes once,
// and publishes only after file and directory sync. There is no copy fallback:
// crossing filesystems fails rather than silently rewriting the history.
func LinkPartSnapshot(ctx context.Context, dir string, reader PartSnapshotReader) (PartSnapshot, error) {
	return linkPartSnapshot(ctx, dir, reader, false)
}

// LinkMoveSnapshot adds discovery data only for parts offered to an empty
// coverage mount. The data files retain their original content addresses.
func LinkMoveSnapshot(ctx context.Context, dir string, reader PartSnapshotReader) (PartSnapshot, error) {
	return linkPartSnapshot(ctx, dir, reader, true)
}

func linkPartSnapshot(ctx context.Context, dir string, reader PartSnapshotReader, indexNames bool) (out PartSnapshot, err error) {
	files, err := reader.ReadPartFiles(ctx)
	if err != nil {
		return out, err
	}
	if err = os.Mkdir(dir, 0700); err != nil {
		return out, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(dir)
		}
	}()
	out.Version = 1
	seen := make(map[string]bool)
	var paths map[string]bool
	if indexNames {
		paths = make(map[string]bool, len(files))
		for _, part := range files {
			paths[part.Path] = true
		}
	}
	for i, p := range files {
		if err = ctx.Err(); err != nil {
			return out, err
		}
		stage := filepath.Join(dir, fmt.Sprintf("pin-%08d", i))
		st, e := os.Lstat(p.Path)
		if e != nil {
			return out, e
		}
		if !st.Mode().IsRegular() {
			return out, errors.New("part is not a regular file")
		}
		if err = os.Link(p.Path, stage); err != nil {
			return out, err
		}
		f, e := os.Open(stage)
		if e != nil {
			return out, e
		}
		h := sha256.New()
		n, e := io.Copy(h, f)
		if e == nil {
			e = f.Sync()
		}
		e = errors.Join(e, f.Close())
		if e != nil {
			return out, e
		}
		id := hex.EncodeToString(h.Sum(nil))
		if (p.ID != "" && p.ID != id) || (p.SHA256 != "" && p.SHA256 != id) || (p.Bytes != 0 && p.Bytes != n) {
			return out, errors.New("source part checksum or size mismatch")
		}
		if data, descriptor := strings.CutSuffix(p.Path, ".sst.descriptor"); descriptor && paths[data+".sst"] && n <= v2part.MaxDescriptorBytes {
			id, n, err = pinMoveDescriptor(ctx, stage, data+".sst", id, n)
			if err != nil {
				return out, err
			}
		}
		if seen[id] {
			_ = os.Remove(stage)
			continue
		}
		seen[id] = true
		if err = os.Rename(stage, filepath.Join(dir, id+".part")); err != nil {
			return out, err
		}
		out.Parts = append(out.Parts, SnapshotPart{ID: id, Bytes: n, SHA256: id, Dictionary: p.Dictionary})
	}
	f, err := os.OpenFile(filepath.Join(dir, "snapshot.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return out, err
	}
	err = WritePartSnapshot(f, out)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = SyncPartDirectory(dir)
	}
	if err == nil {
		err = SyncPartDirectory(filepath.Dir(dir))
	}
	return out, err
}

// SyncPartDirectory makes renamed files durable before publishing completion.
func SyncPartDirectory(dir string) error {
	f, err := ownerFS.OpenDir(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
