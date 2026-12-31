package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestStreamedMoveFileWaitsForSyncedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, err := os.Create(filepath.Join(t.TempDir(), "staged"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteString("abcdtail"); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		reader := &streamedMoveFile{
			File: f, ctx: t.Context(), end: 4, tail: []byte("tail"), digest: sha256.New(),
			changed: make(chan struct{}, 1), window: make([]byte, 0, 4),
		}
		var metadata [4]byte
		if _, err := reader.ReadAt(metadata[:], 4); err != nil || string(metadata[:]) != "tail" {
			t.Fatalf("trailer not readable before the prefix: %q, %v", metadata, err)
		}
		done := make(chan error, 1)
		var prefix [2]byte
		go func() {
			_, err := reader.ReadAt(prefix[:], 0)
			done <- err
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("read returned before the synced prefix was published")
		default:
		}
		reader.advance(2)
		if err := <-done; err != nil || string(prefix[:]) != "ab" {
			t.Fatalf("first prefix not readable: %q, %v", prefix, err)
		}
		reader.advance(4)
		if _, err := reader.ReadAt(prefix[:], 2); err != nil || string(prefix[:]) != "cd" {
			t.Fatalf("final prefix not readable: %q, %v", prefix, err)
		}
	})
}

func TestCoverageMoveJournalStreamAdmission(t *testing.T) {
	small, smallDesc, smallLayout := coverageMoveFiles(t, "journal-stream", 3)
	large, largeDesc, largeLayout := coverageMoveFiles(t, "journal-stream-large", 1200)
	good, goodDesc, goodLayout := coverageMoveFiles(t, "journal-stream-good", 3)
	goodSidecar, err := goodDesc.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		uploadErr string
	}{
		{name: "valid"},
		{name: "SST-body", uploadErr: "checksum"},
		{name: "SST-data-block", uploadErr: "checksum mismatch at"},
		{name: "wire-digest", uploadErr: "checksum or size mismatch"},
		{name: "descriptor"},
		{name: "undeclared-vshard", uploadErr: "part vshard inventory mismatch"},
		{name: "archive-policy", uploadErr: "invalid mounted rollup metadata"},
		{name: "truncation", uploadErr: "checksum or size mismatch"},
		{name: "record-order", uploadErr: "mounted record outside source frontier or policy"},
		{name: "bad-first", uploadErr: "part vshard inventory mismatch"},
		{name: "bad-last", uploadErr: "part vshard inventory mismatch"},
		{name: "last-block-last-file", uploadErr: "checksum mismatch at"},
		{name: "truncated-after-sync", uploadErr: "received move file changed since checksum"},
		{name: "different-scanned-bytes", uploadErr: "checksum or size mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sst, descriptor, layout, offset := small, smallDesc, smallLayout, smallLayout.first
			if tc.name == "last-block-last-file" {
				sst, descriptor, layout, offset = large, largeDesc, largeLayout, largeLayout.last
			}
			transfer, body, sidecar := corruptCoverageMove(t, tc.name, sst, descriptor, offset)
			file := func(body []byte) v2core.SnapshotPart {
				digest := fmt.Sprintf("%x", sha256.Sum256(body))
				return v2core.SnapshotPart{ID: digest, SHA256: digest, Bytes: int64(len(body))}
			}
			sstFile := file(transfer)
			page := MoveManifestChunk{Parts: []v2core.SnapshotPart{sstFile, file(sidecar)}}
			before := tc.name == "bad-last" || tc.name == "last-block-last-file"
			after := tc.name == "bad-first"
			if before || after {
				page.Parts = append(page.Parts, file(good), file(goodSidecar))
			}
			_, root, err := page.Encode()
			if err != nil {
				t.Fatal(err)
			}
			admin, store, _ := moveProgressFixture(t)
			t.Cleanup(func() { _ = admin.Close() })
			fenced := false
			fence := func(run func() error) error {
				fenced = true
				return run()
			}
			admin.EnableCoverageMount(fence, nil)
			m, err := admin.startMoveJournal(MoveJournalRequest{MoveManifest: MoveManifest{Root: root, Files: len(page.Parts)}, Now: 1010, Mount: true})
			if err != nil {
				t.Fatal(err)
			}
			j, err := admin.openMoveJournal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := j.addManifest(0, page); err != nil {
				t.Fatal(err)
			}
			path := j.filePath(sstFile.ID)
			streamed := 0
			store.cfg.Hooks.Stage = func(stage string) {
				switch stage {
				case "move-sst-tail-synced":
					streamed++
					if tc.name == "different-scanned-bytes" {
						changeSyncedMoveFile(t, path+".partial", int64(len(transfer)-13), false)
					}
				case "move-sst-file-synced":
					if tc.name == "truncated-after-sync" {
						changeSyncedMoveFile(t, path, int64(len(transfer)-1), true)
					}
				}
			}
			send := func(method, action string, body []byte) *httptest.ResponseRecorder {
				response := httptest.NewRecorder()
				admin.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), method, "/admin/v2/move/"+action, bytes.NewReader(body)))
				return response
			}
			var upload bytes.Buffer
			frame := func(index, tail int, body []byte) {
				t.Helper()
				if err := WriteMoveFrame(&upload, index, tail); err != nil {
					t.Fatal(err)
				}
				end := int(page.Parts[index].Bytes) - tail
				if tail != 0 {
					upload.Write(body[end:])
				}
				upload.Write(body[:end])
			}
			frame(1, 0, sidecar)
			if before || after {
				frame(3, 0, goodSidecar)
			}
			if before {
				frame(2, goodLayout.tail, good)
			}
			if tc.name == "truncation" {
				body = transfer
			}
			frame(0, layout.tail, body)
			if tc.name == "truncation" {
				upload.Truncate(upload.Len() - 1)
			}
			if after {
				frame(2, goodLayout.tail, good)
			}

			response := send(http.MethodPut, "batch?id="+m.ID+"&start=0&stream=1", upload.Bytes())
			if tc.uploadErr == "" {
				if response.Code != http.StatusOK {
					t.Fatalf("batch failed: %d %s", response.Code, response.Body)
				}
			} else if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), tc.uploadErr) {
				t.Fatalf("expected %q, got %d %s", tc.uploadErr, response.Code, response.Body)
			}
			if tc.name != "descriptor" && streamed == 0 {
				t.Fatal("the test did not exercise streamed validation")
			}
			if err := admin.Close(); err != nil {
				t.Fatal(err)
			}
			admin = NewMoveAdmin(filepath.Dir(admin.root), store, admin.onOwner)
			admin.EnableCoverageMount(fence, nil)
			if tc.name != "valid" {
				got, err := admin.load(m.ID)
				if err != nil {
					t.Fatal(err)
				}
				wantTransfer := 0
				if tc.name == "descriptor" {
					wantTransfer = len(page.Parts)
				}
				if got.Journal.TransferFiles != wantTransfer || got.PartsDone != 0 || got.VerifyCount != 0 || got.Done {
					t.Fatalf("rejected batch left verified receipts: %+v progress=%+v", got, got.Journal)
				}
				j, err = admin.openMoveJournal(got)
				if err != nil {
					t.Fatal(err)
				}
				if parts, err := j.adoptionParts(); err != nil || len(parts) != 0 {
					t.Fatalf("rejected batch left adoptable parts: %v, %v", parts, err)
				}
			}
			response = send(http.MethodPost, "adopt?id="+m.ID, nil)
			if tc.name == "valid" {
				if response.Code != http.StatusOK || !fenced {
					t.Fatalf("valid adoption did not publish: %d %s", response.Code, response.Body)
				}
				return
			}
			if response.Code != http.StatusBadRequest || fenced {
				t.Fatalf("rejected batch reached the mount: %d %s", response.Code, response.Body)
			}
			pin := store.Core.DBs()[0].NewSnapshot()
			defer pin.Close()
			if err := v2core.VisitSealedParts(t.Context(), pin, func(*v2part.Descriptor, []byte) error {
				t.Error("rejected batch published a part")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func changeSyncedMoveFile(t *testing.T, path string, offset int64, truncate bool) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if truncate {
		if err := f.Truncate(offset); err != nil {
			t.Fatal(err)
		}
	} else {
		var b [1]byte
		if _, err := f.ReadAt(b[:], offset); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 1 // Footer padding is outside Pebble's block checksums.
		if _, err := f.WriteAt(b[:], offset); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
}
