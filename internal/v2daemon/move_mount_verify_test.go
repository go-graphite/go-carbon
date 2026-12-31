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

func coverageMoveFiles(t *testing.T, prefix string) ([]byte, v2part.Descriptor, uint64) {
	t.Helper()
	root := t.TempDir()
	donor, err := Open(root, Config{Layer: 3, Producers: 1, Shards: 1, SealInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = donor.Close() })
	var apps []Application
	for i, suffix := range []string{"a", "b", "c"} {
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
	if err != nil || len(d.VShards) != 3 {
		t.Fatalf("want three distinct vshards, got %v: %v", d.VShards, err)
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
	if err != nil || len(layout.Data) == 0 {
		t.Fatalf("want at least one SST data block: %v", err)
	}
	first := layout.Data[0]
	return sst, d, first.Offset + first.Length/2
}

func TestCoverageMoveRejectsInvalidFiles(t *testing.T) {
	sst, descriptor, dataOffset := coverageMoveFiles(t, "mount")
	goodSST, goodDescriptor, _ := coverageMoveFiles(t, "other")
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
			d := descriptor
			transfer := sst
			switch tc.name {
			case "SST-data-block":
				// Both SHA-256 checks must pass. The original Pebble block
				// checksum must still reject the changed data.
				transfer = bytes.Clone(sst)
				transfer[dataOffset] ^= 1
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
			body := transfer
			switch tc.name {
			case "SST-body":
				body = bytes.Clone(sst)
				body[len(body)/4] ^= 1
			case "truncation":
				body = sst[:len(sst)-1]
			case "descriptor":
				// Give the corrupted file a matching transfer digest. It must still fail descriptor admission.
				sidecar[0] ^= 1
			}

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

			uploadOK(sidecarFile, sidecar, "")
			if tc.name == "bad-last" {
				uploadGood()
			}
			response = upload(sstFile, body)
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
