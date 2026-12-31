package v2daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/v2core"
)

func TestMoveJournalRecoversUnpublishedCheckpoint(t *testing.T) {
	admin, store, _ := moveProgressFixture(t)
	t.Cleanup(func() { _ = admin.Close() })
	const payload = "receipt after the last published record"
	sum := sha256.Sum256([]byte(payload))
	digest := hex.EncodeToString(sum[:])
	page := MoveManifestChunk{Parts: []v2core.SnapshotPart{{ID: digest, SHA256: digest, Bytes: int64(len(payload))}}}
	_, root, err := page.Encode()
	if err != nil {
		t.Fatal(err)
	}
	m, err := admin.startMoveJournal(MoveJournalRequest{MoveManifest: MoveManifest{Root: root, Files: 1}})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(admin.root, m.ID)
	old, err := os.ReadFile(filepath.Join(dir, "record.json"))
	if err != nil {
		t.Fatal(err)
	}
	j, err := admin.openMoveJournal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.addManifest(0, page); err != nil {
		t.Fatal(err)
	}
	if err = admin.receiveMoveBatch(t.Context(), j, 0, strings.NewReader(payload), false); err != nil {
		t.Fatal(err)
	}
	if err = writeMoveFile(dir, "record.json", old); err != nil {
		t.Fatal(err)
	}
	if err = admin.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := NewMoveAdmin(filepath.Dir(admin.root), store, admin.onOwner)
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.load(m.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Journal.ManifestFiles != 1 || got.Journal.TransferFiles != 1 ||
		got.BytesTransferred != int64(len(payload)) || got.PartsDone != 0 || got.Done {
		t.Fatalf("reopened status lost the checkpoint: %+v progress=%+v", got, got.Journal)
	}
	w := httptest.NewRecorder()
	reopened.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/admin/v2/move/batch?id="+m.ID+"&start=0", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("replay of committed batch failed: %s", w.Body)
	}
}
