package v2daemon

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const (
	MoveBatchFiles       = 512
	MoveManifestBytes    = 32 << 20
	moveBatchBytes       = 64 << 20
	MoveStreamType       = "application/vnd.go-carbon.move-stream"
	MoveStreamFrameBytes = 6
)

type MoveManifest struct {
	Root   string
	Files  int
	Export *MoveExport `json:",omitempty"`
}

// MoveExport carries the fenced snapshot identity shared with legacy copy.
// Root in MoveManifest commits to the linked transport pages separately.
type MoveExport struct {
	Epoch    uint64
	Manifest v2part.Digest
}

type MoveJournalRequest struct {
	MoveManifest
	Now   int64
	Mount bool `json:",omitempty"`
}

// MoveManifestChunk binds an ordered page to the remainder of the inventory.
// Root commits to the first page. The last page has an empty Next digest.
type MoveManifestChunk struct {
	Next  string
	Parts []v2core.SnapshotPart
}

func (c MoveManifestChunk) Encode() ([]byte, string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(b)
	return b, hex.EncodeToString(digest[:]), nil
}

type MoveJournalProgress struct {
	ManifestFiles int
	TransferFiles int
}

type MoveBatch struct {
	Start  int
	Files  []string
	Stream bool `json:",omitempty"`
}

// WriteMoveFrame precedes each streamed file with its index in the requested
// batch and the length of its SST trailer. A nonzero trailer is sent before
// the rest of the file, with every original byte sent exactly once.
func WriteMoveFrame(w io.Writer, index, tail int) error {
	var header [MoveStreamFrameBytes]byte
	binary.BigEndian.PutUint16(header[:2], uint16(index))
	binary.BigEndian.PutUint32(header[2:], uint32(tail))
	n, err := w.Write(header[:])
	if err == nil && n != len(header) {
		return io.ErrShortWrite
	}
	return err
}

func readMoveFrame(r io.Reader) (index, tail int, err error) {
	var header [MoveStreamFrameBytes]byte
	_, err = io.ReadFull(r, header[:])
	return int(binary.BigEndian.Uint16(header[:2])), int(binary.BigEndian.Uint32(header[2:])), err
}
