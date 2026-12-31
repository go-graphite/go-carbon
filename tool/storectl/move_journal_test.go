package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2daemon"
)

func journalTestManifest(t *testing.T, snapshot moveSnapshot) (v2daemon.MoveManifest, map[string][]byte) {
	t.Helper()
	pages := make(map[string][]byte)
	next := ""
	end := len(snapshot.Manifest.Parts)
	if end < 5 || end > v2daemon.MoveBatchFiles+3 {
		t.Fatalf("want 5–515 real pinned files, got %d", end)
	}
	for _, start := range []int{3, 2, 1, 0} {
		c := v2daemon.MoveManifestChunk{Parts: snapshot.Manifest.Parts[start:end], Next: next}
		b, digest, err := c.Encode()
		if err != nil {
			t.Fatal(err)
		}
		pages[strconv.Itoa(start)], next, end = b, digest, start
	}
	return v2daemon.MoveManifest{Root: next, Files: len(snapshot.Manifest.Parts)}, pages
}

func TestMoveJournalProcessResume(t *testing.T) {
	donor := startMoveChild(t, t.TempDir(), "", false)
	var snapshot moveSnapshot
	moveGet(t, donor.addr.HTTP, "/snapshot", &snapshot)
	var expected map[string]map[string]uint64
	moveGet(t, donor.addr.HTTP, "/read", &expected)
	if len(expected) == 0 {
		t.Fatal("empty reference")
	}
	header, pages := journalTestManifest(t, snapshot)
	var expectedBytes int64
	for _, p := range snapshot.Manifest.Parts {
		expectedBytes += p.Bytes
	}
	realSource := partSnapshotHandler(snapshot.Directory, snapshot.Manifest, "")

	for _, who := range []string{"sender", "receiver"} {
		for _, after := range []int{1, 2, 3, 4} {
			t.Run(fmt.Sprintf("%s/cut-%d", who, after), func(t *testing.T) {
				root := t.TempDir()
				if err := os.WriteFile(filepath.Join(root, "target"), nil, 0600); err != nil {
					t.Fatal(err)
				}
				mid := after == 4
				cut := "move-receipt-batch"
				if mid && who == "receiver" {
					cut = "move-receipt-mid-batch"
				}
				if mid && who == "sender" {
					cut = ""
				}
				t.Setenv("MOVE_PROGRESS_CUT", cut)
				t.Setenv("MOVE_PROGRESS_CUT_AFTER", strconv.Itoa(after-1))
				target := startMoveChild(t, root, "", false)

				blocked := make(chan struct{})
				var requests atomic.Int64
				source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/move-manifest/chunk" {
						page := pages[r.URL.Query().Get("start")]
						if page == nil {
							http.NotFound(w, r)
							return
						}
						_, _ = w.Write(page)
						return
					}
					if r.URL.Path == "/move-parts" && requests.Add(1) == 4 && mid && who == "sender" {
						f := snapshot.Manifest.Parts[3]
						raw, err := os.Open(filepath.Join(snapshot.Directory, f.ID+".part"))
						if err != nil {
							t.Error(err)
							return
						}
						w.Header().Set("Content-Length", strconv.FormatInt(f.Bytes, 10))
						_, err = io.CopyN(w, raw, f.Bytes/2)
						if err != nil {
							t.Error(err)
						}
						_ = raw.Close()
						w.(http.Flusher).Flush()
						close(blocked)
						<-r.Context().Done()
						return
					}
					realSource.ServeHTTP(w, r)
				}))
				defer source.Close()

				initial := progressCall(t, target.addr.HTTP, "start", v2daemon.MoveJournalRequest{MoveManifest: header, Now: time.Now().Unix()})
				copier := startProgressCopier(t, target.addr.HTTP, source.URL, initial.ID)
				if mid && who == "sender" {
					select {
					case <-blocked:
					case <-time.After(25 * time.Second):
						t.Fatal("sender did not reach mid-batch")
					}
				} else {
					waitProgressCut(t, root)
				}
				before := progressCall(t, target.addr.HTTP, "status?id="+initial.ID, nil)
				if before.Journal == nil || before.Journal.ManifestFiles != header.Files ||
					before.Journal.TransferFiles != min(after, 3) {
					t.Fatalf("unexpected checkpoint at cut: %+v progress=%+v", before, before.Journal)
				}
				if who == "receiver" {
					_ = target.cmd.Process.Kill()
					_ = target.cmd.Wait()
				}
				_ = copier.Process.Kill()
				_ = copier.Wait()
				if who == "receiver" {
					target = startMoveChild(t, root, "", false)
				}
				if err := os.WriteFile(filepath.Join(root, "cut-release"), nil, 0600); err != nil {
					t.Fatal(err)
				}

				client := &http.Client{Timeout: 20 * time.Second}
				replay := "manifest?id=" + initial.ID + "&start=0"
				var retried v2daemon.MoveStatus
				if err := moveHTTP(t.Context(), client, target.addr.HTTP, http.MethodPost, replay, bytes.NewReader(pages["0"]), &retried); err != nil {
					t.Fatal(err)
				}
				if retried.Journal == nil || *retried.Journal != *before.Journal {
					t.Fatalf("manifest retry changed progress: %+v", retried.Journal)
				}
				if err := moveHTTP(t.Context(), client, target.addr.HTTP, http.MethodPut, "batch?id="+initial.ID+"&start=0", nil, &retried); err != nil {
					t.Fatal(err)
				}
				if retried.Journal == nil || *retried.Journal != *before.Journal || retried.VerifyCount != before.VerifyCount {
					t.Fatalf("transfer retry changed progress: %+v", retried)
				}

				if err := copyMoveWithToken(target.addr.HTTP, source.URL, initial.ID, "", 0, false, io.Discard); err != nil {
					t.Fatal(err)
				}
				final := progressCall(t, target.addr.HTTP, "status?id="+initial.ID, nil)
				if !final.Done || final.PartsDone != header.Files || final.VerifyCount != uint64(header.Files) ||
					final.BytesDone != expectedBytes || final.BytesTransferred != expectedBytes {
					t.Fatalf("inexact final checkpoint: %+v", final)
				}
				var got map[string]map[string]uint64
				moveGet(t, target.addr.HTTP, "/read", &got)
				if !reflect.DeepEqual(got, expected) {
					t.Fatalf("recovered names or slots differ: got %d names, want %d", len(got), len(expected))
				}
				entries, err := os.ReadDir(filepath.Join(root, "moves", initial.ID))
				if err != nil || len(entries) != 1 || entries[0].Name() != "record.json" {
					t.Fatalf("unreleased move files: %v %v", entries, err)
				}
				t.Logf("checkpoint=%d/%d mid=%v exact_names=%d transferred_bytes=%d", before.Journal.TransferFiles, header.Files, mid, len(got), final.BytesTransferred)
			})
		}
	}
}

func TestMoveChunkManifestBoundaries(t *testing.T) {
	donor := startMoveChild(t, t.TempDir(), "", false)
	var snapshot moveSnapshot
	moveGet(t, donor.addr.HTTP, "/snapshot", &snapshot)
	source := httptest.NewServer(partSnapshotHandler(snapshot.Directory, snapshot.Manifest, "secret"))
	defer source.Close()
	var header v2daemon.MoveManifest
	if err := readMoveSource(source.Client(), source.URL, "", "/move-manifest", &header); err == nil {
		t.Fatal("unauthenticated manifest request succeeded")
	}
	if err := readMoveSource(source.Client(), source.URL, "secret", "/move-manifest", &header); err != nil {
		t.Fatal(err)
	}
	var chunk v2daemon.MoveManifestChunk
	if err := readMoveSource(source.Client(), source.URL, "secret", "/move-manifest/chunk?start=0", &chunk); err != nil {
		t.Fatal(err)
	}
	_, digest, err := chunk.Encode()
	if err != nil || digest != header.Root || header.Files != len(chunk.Parts) || chunk.Next != "" {
		t.Fatalf("manifest does not commit to chunk: %+v %s %v", header, digest, err)
	}

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "target"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	target := startMoveChild(t, root, "", false)
	started := progressCall(t, target.addr.HTTP, "start", v2daemon.MoveJournalRequest{MoveManifest: header})
	action := "manifest?id=" + started.ID + "&start=0"
	chunk.Parts[0].Bytes++
	b, err := json.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	if err := moveHTTP(t.Context(), source.Client(), target.addr.HTTP, http.MethodPost, action, bytes.NewReader(b), &started); err == nil {
		t.Fatal("receiver accepted mutated manifest")
	}
	if err := copyMoveWithToken(target.addr.HTTP, source.URL, started.ID, "secret", 0, false, io.Discard); err != nil {
		t.Fatal(err)
	}
}
