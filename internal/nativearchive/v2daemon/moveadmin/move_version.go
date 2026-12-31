package moveadmin

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core/movecatalog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const moveVersion = 1
const maxMoveRecord = 256 << 20

var moveID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

type moveOwnerRecord struct {
	Version       int          `json:"version"`
	Destination   string       `json:"destination"`
	MapSHA256     string       `json:"map_sha256"`
	CatalogGroup  v2part.Group `json:"catalog_group"`
	CatalogSHA256 string       `json:"catalog_sha256"`
}

// MoveRequest identifies one operation, pinned to both completed-copy receipts and the
// map the destination administrator has bound to the local owner.
type MoveRequest struct {
	ID              string `json:"id"`
	Destination     string `json:"destination"`
	MapSHA256       string `json:"map_sha256"`
	SnapshotSHA256  string `json:"snapshot_sha256"`
	PlacementSHA256 string `json:"placement_sha256"`
}

func (r MoveRequest) valid() bool {
	return moveID.MatchString(r.ID) && r.Destination != "" &&
		moveDigest(r.MapSHA256) && moveDigest(r.SnapshotSHA256) && moveDigest(r.PlacementSHA256)
}

func moveDigest(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == s
}

// MoveIntent is published with the verified bytes and both original receipts.
// It describes reservations for later adoption. The active catalog ignores it.
type MoveIntent struct {
	Version int                    `json:"version"`
	Owner   moveOwnerRecord        `json:"owner"`
	Request MoveRequest            `json:"request"`
	Format  string                 `json:"format"`
	Parts   int                    `json:"parts"`
	Files   int                    `json:"files"`
	Names   []movecatalog.MoveName `json:"names"`
}

func readMoveRecord[T any](root *os.Root, name string) (out T, err error) {
	st, err := root.Lstat(name)
	if err != nil {
		return out, err
	}
	if !st.Mode().IsRegular() || st.Size() > maxMoveRecord {
		return out, fmt.Errorf("invalid move record %q", name)
	}
	f, err := root.Open(name)
	if err != nil {
		return out, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	d := json.NewDecoder(io.LimitReader(f, maxMoveRecord+1))
	d.DisallowUnknownFields()
	if err := d.Decode(&out); err != nil {
		return out, err
	}
	if err := d.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return out, fmt.Errorf("trailing data in move record %q", name)
	}
	return out, nil
}

func writeMoveRecord(root *os.Root, name string, value any) (err error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(raw) > maxMoveRecord {
		return fmt.Errorf("move record %q exceeds size limit", name)
	}
	tmp := name + ".tmp"
	if err := root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = root.Remove(tmp)
		}
	}()
	_, err = io.Copy(f, bytes.NewReader(raw))
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		return err
	}
	return syncMoveDir(root)
}

func syncMoveDir(root *os.Root) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
