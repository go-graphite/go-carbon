package v2daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const (
	MoveBatchFiles    = 512
	MoveManifestBytes = 32 << 20
	moveBatchBytes    = 64 << 20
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
	Start int
	Files []string
}
