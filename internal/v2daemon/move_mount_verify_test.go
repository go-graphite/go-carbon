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

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func coverageMoveFiles(t *testing.T) ([]byte, v2part.Descriptor) {
	t.Helper()
	root := t.TempDir()
	donor, err := Open(root, Config{Layer: 3, Producers: 1, Shards: 1, SealInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = donor.Close() })
	var apps []Application
	for i, name := range []v2part.ID{"mount.a", "mount.b", "mount.c"} {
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
	return sst, d
}

func TestCoverageMoveRejectsInvalidFiles(t *testing.T) {
	sst, descriptor := coverageMoveFiles(t)
	cases := []struct {
		name      string
		uploadErr string
	}{
		{name: "valid"},
		{name: "SST-body", uploadErr: "checksum or size mismatch"},
		{name: "descriptor"},
		{name: "undeclared-vshard", uploadErr: "part vshard inventory mismatch"},
		{name: "archive-policy", uploadErr: "invalid mounted rollup metadata"},
		{name: "truncation", uploadErr: "checksum or size mismatch"},
		{name: "record-order", uploadErr: "mounted record outside source frontier or policy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := descriptor
			switch tc.name {
			case "undeclared-vshard":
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
			body := sst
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
			sstFile, sidecarFile := file(sst), file(sidecar)
			begin, err := json.Marshal(MoveCopyRequest{
				Now: 1010, Mount: true,
				Snapshot: v2core.PartSnapshot{Version: 1, Parts: []v2core.SnapshotPart{sstFile, sidecarFile}},
			})
			if err != nil {
				t.Fatal(err)
			}
			response := send(http.MethodPost, "begin", begin)
			var status MoveStatus
			if err := json.Unmarshal(response.Body.Bytes(), &status); response.Code != http.StatusOK || err != nil {
				t.Fatalf("begin: %d %s", response.Code, response.Body)
			}
			response = send(http.MethodPut, "part?id="+status.ID+"&part="+sidecarFile.ID, sidecar)
			if response.Code != http.StatusOK {
				t.Fatalf("descriptor receipt: %d %s", response.Code, response.Body)
			}
			response = send(http.MethodPut, "part?id="+status.ID+"&part="+sstFile.ID, body)
			if tc.uploadErr == "" {
				if response.Code != http.StatusOK {
					t.Fatalf("SST receipt: %d %s", response.Code, response.Body)
				}
			} else if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), tc.uploadErr) {
				t.Fatalf("expected %q, got %d %s", tc.uploadErr, response.Code, response.Body)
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
