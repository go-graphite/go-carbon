package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

type coverageMoveLayout struct {
	first, last, tail int
}

func coverageMoveFiles(t *testing.T, prefix string, count int) ([]byte, v2part.Descriptor, coverageMoveLayout) {
	t.Helper()
	root := t.TempDir()
	donor, err := Open(root, Config{Layer: 3, Producers: 1, Shards: 1, SealInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = donor.Close() })
	var apps []Application
	for i := range count {
		suffix := fmt.Sprintf("%04d", i)
		if count == 3 {
			suffix = string(rune('a' + i))
		}
		name := v2part.ID(prefix + "." + suffix)
		policy, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{
			Name: name, Group: "test",
			Config: sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 10, Count: 120}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		apps = append(apps, Application{
			Name: string(name), Policy: policy, Order: uint64(i + 1), Clock: 1010,
			Points: []points.Point{{Timestamp: 1000, Value: 1}}, Sequence: []uint64{1},
		})
	}
	p := donor.Producers[0]
	if err := p.AppendApplications(apps); err != nil {
		t.Fatal(err)
	}
	if err := p.Flush(); err != nil {
		t.Fatal(err)
	}
	pin := donor.Core.DBs()[0].NewSnapshot()
	defer pin.Close()
	reader := v2core.SealedSnapshotReader{
		Snapshot: pin, Directory: filepath.Join(root, "placement-group-00000001", "core", "owner-000"),
	}
	files, err := reader.ReadPartFiles(t.Context())
	if err != nil || len(files) != 2 {
		t.Fatalf("want one SST and descriptor, got %d: %v", len(files), err)
	}
	sst, err := os.ReadFile(files[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(files[1].Path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(b)
	if err != nil || count == 3 && len(d.VShards) != 3 {
		t.Fatalf("unexpected descriptor vshards %v: %v", d.VShards, err)
	}
	f, err := os.Open(files[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	readable, err := sstable.NewSimpleReadable(f)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	table, err := sstable.NewReader(readable, sstable.ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	layout, err := table.Layout()
	if err != nil || len(layout.Data) == 0 || count > 3 && len(layout.Data) < 2 {
		t.Fatalf("want at least one SST data block: %v", err)
	}
	first, last := layout.Data[0], layout.Data[len(layout.Data)-1]
	tail := len(sst) - int(table.Properties.DataSize)
	return sst, d, coverageMoveLayout{
		first: int(first.Offset + first.Length/2),
		last:  int(last.Offset + last.Length/2),
		tail:  tail,
	}
}

func TestCoverageMoveRejectsInvalidFiles(t *testing.T) {
	sst, descriptor, layout := coverageMoveFiles(t, "mount", 3)
	goodSST, goodDescriptor, _ := coverageMoveFiles(t, "other", 3)
	goodSidecar, err := goodDescriptor.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name      string
		uploadErr string
	}{
		{name: "valid"},
		{name: "SST-body", uploadErr: "checksum or size mismatch"},
		{name: "SST-data-block", uploadErr: "checksum mismatch at"},
		{name: "SST-after-receipt", uploadErr: "received move file changed since checksum"},
		{name: "descriptor"},
		{name: "undeclared-vshard", uploadErr: "part vshard inventory mismatch"},
		{name: "archive-policy", uploadErr: "invalid mounted rollup metadata"},
		{name: "truncation", uploadErr: "checksum or size mismatch"},
		{name: "record-order", uploadErr: "mounted record outside source frontier or policy"},
		{name: "bad-first", uploadErr: "part vshard inventory mismatch"},
		{name: "bad-last", uploadErr: "part vshard inventory mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transfer, body, sidecar := corruptCoverageMove(t, tc.name, sst, descriptor, layout.first)

			admin, target, _ := moveProgressFixture(t)
			fenced := false
			admin.EnableCoverageMount(func(run func() error) error {
				fenced = true
				return run()
			}, nil)
			send := func(method, path string, body []byte) *httptest.ResponseRecorder {
				response := httptest.NewRecorder()
				admin.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), method, "/admin/v2/move/"+path, bytes.NewReader(body)))
				return response
			}
			file := func(body []byte) v2core.SnapshotPart {
				id := fmt.Sprintf("%x", sha256.Sum256(body))
				return v2core.SnapshotPart{ID: id, SHA256: id, Bytes: int64(len(body))}
			}
			sstFile, sidecarFile := file(transfer), file(sidecar)
			files := []v2core.SnapshotPart{sstFile, sidecarFile}
			goodFile, goodSidecarFile := file(goodSST), file(goodSidecar)
			if tc.name == "bad-first" || tc.name == "bad-last" {
				files = append(files, goodFile, goodSidecarFile)
			}
			begin, err := json.Marshal(MoveCopyRequest{
				Now: 1010, Mount: true,
				Snapshot: v2core.PartSnapshot{Version: 1, Parts: files},
			})
			if err != nil {
				t.Fatal(err)
			}
			response := send(http.MethodPost, "begin", begin)
			var status MoveStatus
			if err := json.Unmarshal(response.Body.Bytes(), &status); response.Code != http.StatusOK || err != nil {
				t.Fatalf("begin: %d %s", response.Code, response.Body)
			}
			upload := func(part v2core.SnapshotPart, body []byte) *httptest.ResponseRecorder {
				return send(http.MethodPut, "part?id="+status.ID+"&part="+part.ID, body)
			}
			uploadOK := func(part v2core.SnapshotPart, body []byte, want string) {
				t.Helper()
				response := upload(part, body)
				var receipt MoveStatus
				if err := json.Unmarshal(response.Body.Bytes(), &receipt); response.Code != http.StatusOK || err != nil {
					t.Fatalf("upload: %d %s", response.Code, response.Body)
				}
				for _, f := range receipt.Parts {
					if f.Name == part.ID && (want == "" || f.State == want) {
						return
					}
				}
				t.Fatalf("file %s did not reach %s: %+v", part.ID, want, receipt.Parts)
			}
			uploadGood := func() {
				t.Helper()
				// An SST can arrive before its descriptor. The descriptor
				// receipt must verify the waiting SST while other files remain.
				uploadOK(goodFile, goodSST, "received")
				uploadOK(goodSidecarFile, goodSidecar, "verified")
				response := send(http.MethodGet, "status?id="+status.ID, nil)
				var receipt MoveStatus
				if err := json.Unmarshal(response.Body.Bytes(), &receipt); response.Code != http.StatusOK || err != nil {
					t.Fatalf("status: %d %s", response.Code, response.Body)
				}
				if !slices.ContainsFunc(receipt.Parts, func(file MoveFileStatus) bool {
					return file.Name == goodFile.ID && file.State == "verified"
				}) {
					t.Fatalf("descriptor left the valid SST unverified: %+v", receipt.Parts)
				}
			}

			if tc.name == "SST-after-receipt" {
				uploadOK(sstFile, sst, "received")
				path := filepath.Join(admin.root, status.ID, sstFile.ID+".part")
				alterSSTAfterReceipt(t, path, sst)
				response = upload(sidecarFile, sidecar)
			} else {
				uploadOK(sidecarFile, sidecar, "")
				if tc.name == "bad-last" {
					uploadGood()
				}
				response = upload(sstFile, body)
			}
			if tc.uploadErr == "" {
				if response.Code != http.StatusOK {
					t.Fatalf("SST receipt: %d %s", response.Code, response.Body)
				}
			} else if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), tc.uploadErr) {
				t.Fatalf("expected %q, got %d %s", tc.uploadErr, response.Code, response.Body)
			}

			if tc.name == "bad-first" {
				uploadGood()
			}
			response = send(http.MethodPost, "adopt?id="+status.ID, nil)
			if tc.name == "valid" {
				if response.Code != http.StatusOK || !fenced {
					t.Fatalf("valid adoption did not publish: %d %s", response.Code, response.Body)
				}
				return
			}
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "unverified parts") || fenced {
				t.Fatalf("invalid files reached the mount: %d %s", response.Code, response.Body)
			}
			pin := target.Core.DBs()[0].NewSnapshot()
			defer pin.Close()
			err = v2core.VisitSealedParts(t.Context(), pin, func(*v2part.Descriptor, []byte) error {
				t.Error("rejected move published a part")
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func corruptCoverageMove(t *testing.T, name string, sst []byte, d v2part.Descriptor, offset int) (transfer, body, sidecar []byte) {
	t.Helper()
	transfer = sst
	switch name {
	case "SST-data-block", "last-block-last-file":
		// The transfer SHA-256 must pass. The original Pebble block
		// checksum must still reject the changed data.
		transfer = bytes.Clone(sst)
		transfer[offset] ^= 1
		d.SHA256 = sha256.Sum256(transfer)
	case "undeclared-vshard", "bad-first", "bad-last":
		// Keep both key bounds valid so the full walk must find the omitted interior shard.
		d.VShards = []uint16{d.VShards[0], d.VShards[2]}
	case "archive-policy":
		d.Coverage.Policies = slices.Clone(d.Coverage.Policies)
		policy := &d.Coverage.Policies[0]
		var config sealrollup.Config
		if err := json.Unmarshal(policy.Definition, &config); err != nil {
			t.Fatal(err)
		}
		config.Method = sealrollup.Last
		var err error
		policy.Definition, err = json.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		policy.Digest = sha256.Sum256(policy.Definition)
	case "record-order":
		d.Source.MinOrder++
	}
	sidecar, err := d.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	body = transfer
	switch name {
	case "SST-body":
		body = bytes.Clone(sst)
		body[len(body)/4] ^= 1
	case "truncation":
		body = sst[:len(sst)-1]
	case "wire-digest":
		body = bytes.Clone(transfer)
		body[len(body)-13] ^= 1 // Footer padding is outside Pebble's block checksums.
	case "descriptor":
		// Give the corrupted file a matching transfer digest. It must still fail descriptor admission.
		sidecar[0] ^= 1
	}
	return transfer, body, sidecar
}

func alterSSTAfterReceipt(t *testing.T, path string, sst []byte) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// The last padding byte of a RocksDBv2 footer is outside
	// every block checksum and leaves all records unchanged.
	tampered := bytes.Clone(sst)
	tampered[len(tampered)-13] ^= 1
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, tampered, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
}

func TestCoverageMoveJournalValidation(t *testing.T) {
	sst, descriptor, layout := coverageMoveFiles(t, "journal", 3)
	for _, tc := range []struct {
		name      string
		split     bool
		uploadErr string
	}{
		{name: "valid-after-restart", split: true},
		{name: "block-checksum", uploadErr: "checksum mismatch at"},
		{name: "changed-after-restart", split: true, uploadErr: "received move file changed since checksum"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, body := descriptor, sst
			if !tc.split {
				body = bytes.Clone(sst)
				body[layout.first] ^= 1
				d.SHA256 = sha256.Sum256(body)
			}
			sidecar, err := d.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			file := func(body []byte) v2core.SnapshotPart {
				digest := fmt.Sprintf("%x", sha256.Sum256(body))
				return v2core.SnapshotPart{ID: digest, SHA256: digest, Bytes: int64(len(body))}
			}
			sstFile, descriptorFile := file(body), file(sidecar)
			pages := []MoveManifestChunk{{Parts: []v2core.SnapshotPart{sstFile, descriptorFile}}}
			if tc.split {
				pages = []MoveManifestChunk{{Parts: []v2core.SnapshotPart{sstFile}}, {Parts: []v2core.SnapshotPart{descriptorFile}}}
			}
			root := ""
			for i := len(pages) - 1; i >= 0; i-- {
				pages[i].Next = root
				_, root, err = pages[i].Encode()
				if err != nil {
					t.Fatal(err)
				}
			}

			admin, store, _ := moveProgressFixture(t)
			t.Cleanup(func() { _ = admin.Close() })
			fenced := false
			fence := func(run func() error) error {
				fenced = true
				return run()
			}
			admin.EnableCoverageMount(fence, nil)
			m, err := admin.startMoveJournal(MoveJournalRequest{MoveManifest: MoveManifest{Root: root, Files: 2}, Now: 1010, Mount: true})
			if err != nil {
				t.Fatal(err)
			}
			j, err := admin.openMoveJournal(m)
			if err != nil {
				t.Fatal(err)
			}
			for i, page := range pages {
				if err := j.addManifest(i, page); err != nil {
					t.Fatal(err)
				}
			}
			restart := func() {
				t.Helper()
				if err := admin.Close(); err != nil {
					t.Fatal(err)
				}
				admin = NewMoveAdmin(filepath.Dir(admin.root), store, admin.onOwner)
				admin.EnableCoverageMount(fence, nil)
			}
			send := func(method, path string, body []byte) *httptest.ResponseRecorder {
				response := httptest.NewRecorder()
				admin.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), method, "/admin/v2/move/"+path, bytes.NewReader(body)))
				return response
			}
			start, upload := 0, bytes.Join([][]byte{body, sidecar}, nil)
			if tc.split {
				response := send(http.MethodPut, "batch?id="+m.ID+"&start=0", body)
				if response.Code != http.StatusOK {
					t.Fatalf("first batch: %d %s", response.Code, response.Body)
				}
				if tc.uploadErr != "" {
					alterSSTAfterReceipt(t, j.filePath(sstFile.ID), sst)
				}
				restart()
				start, upload = 1, sidecar
			}

			response := send(http.MethodPut, fmt.Sprintf("batch?id=%s&start=%d", m.ID, start), upload)
			if tc.uploadErr == "" {
				if response.Code != http.StatusOK {
					t.Fatalf("valid batch: %d %s", response.Code, response.Body)
				}
				response = send(http.MethodPost, "adopt?id="+m.ID, nil)
				if response.Code != http.StatusOK || !fenced {
					t.Fatalf("valid adoption did not publish: %d %s", response.Code, response.Body)
				}
				return
			}
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), tc.uploadErr) {
				t.Fatalf("expected %q, got %d %s", tc.uploadErr, response.Code, response.Body)
			}

			restart()
			got, err := admin.load(m.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Journal.TransferFiles != start || got.PartsDone != 0 || got.VerifyCount != 0 || got.Done {
				t.Fatalf("rejected batch advanced the restart checkpoint: %+v progress=%+v", got, got.Journal)
			}
			j, err = admin.openMoveJournal(got)
			if err != nil {
				t.Fatal(err)
			}
			parts, err := j.adoptionParts()
			if err != nil || len(parts) != 0 {
				t.Fatalf("rejected batch left adoptable parts: %v, %v", parts, err)
			}
			response = send(http.MethodPost, "adopt?id="+m.ID, nil)
			if response.Code != http.StatusBadRequest || fenced {
				t.Fatalf("rejected batch reached the mount: %d %s", response.Code, response.Body)
			}
		})
	}
}
