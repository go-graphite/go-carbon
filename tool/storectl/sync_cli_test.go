package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/buckyd"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/downsize"
)

func TestSyncCLIExitAndResume(t *testing.T) {
	t.Parallel()
	root, names := sourceFixture(t, false)
	_, secret := sourceConfig(t, root)
	donor, err := chunkstore.Open(root, sourceOptions(false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = donor.Close() })
	target, err := chunkstore.Open("/target", sourceOptions(false).WithFS(sourceFixtureFS{vfs.NewMem()}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	for _, name := range names {
		snapshot, err := donor.Snapshot(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		points := snapshot.Archives[0].Points
		if name == names[1] {
			points = points[:1]
		}
		sourceMetric(t, target, name, points, 7*86400)
	}
	sourceSocket, targetSocket := sourceCarbonPair(t)
	t.Cleanup(func() { _ = sourceSocket.Close(); _ = targetSocket.Close() })
	donorCarbon := sourceCarbon(t, donor, sourceSocket)
	t.Cleanup(func() { _ = donorCarbon.Stop() })
	targetCarbon := sourceCarbon(t, target, targetSocket)
	t.Cleanup(func() { _ = targetCarbon.Stop() })
	config := buckyd.Config{JWTSecretFile: secret, TmpDir: t.TempDir(), MaxTransfers: 2}
	donorHTTP, stopDonor := sourceService(t, donor, config)
	t.Cleanup(stopDonor)
	config.TmpDir = t.TempDir()
	targetService, err := buckyd.New(config, target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = targetService.Stop() })
	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	targetHTTP := &httptest.Server{Listener: listener, Config: &http.Server{Handler: targetService.Handler()}}
	targetHTTP.Start()
	t.Cleanup(targetHTTP.Close)

	namesFile := filepath.Join(t.TempDir(), "names")
	if err := os.WriteFile(namesFile, []byte(strings.Join(names, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cacheDir := t.TempDir()
	env := []string{"HOME=" + cacheDir, "XDG_CACHE_HOME=" + cacheDir, "STORECTL_GRAPHITE_ADDR=127.0.0.1:0"}
	args := []string{"sync", "--names", namesFile, "--source", donorHTTP.URL, "--to", targetHTTP.URL,
		"--jwt-secret", secret, "--carbonserver-port", fmt.Sprint(targetSocket.Addr().(*net.TCPAddr).Port),
		"--streams=1", "--target-health=false", "--cache-threshold=0", "--settle=0s", "--timeout=5s",
		"--retry-interval=1ms", "--max-backoff=2ms", "--no-release-proofs"}

	t.Run("setup failure", func(t *testing.T) {
		state := t.TempDir()
		missingSecret := filepath.Join(state, "missing-secret")
		out, code := storectlProcess(t, env, append(args, "--state", state, "--jwt-secret", missingSecret)...)
		if code != 1 || !strings.Contains(out, "JWT secret file "+missingSecret) || strings.Contains(out, `"event":"sync_io"`) {
			t.Fatalf("setup failure exited %d: %s", code, out)
		}
		if got := syncCLIQuarantine(t, state); len(got) != 0 {
			t.Fatalf("setup failure created quarantine: %v", got)
		}
	})

	t.Run("audit residual", func(t *testing.T) {
		state := t.TempDir()
		out, code := storectlProcess(t, env, append(args, "--state", state, "--no-copy")...)
		checkSyncCLIExit(t, out, code, 2, downsize.ErrSyncResidual.Error())
		var verified struct {
			Digest int `json:"compared_by_digest"`
			Points int `json:"read_point_by_point"`
			Holes  int `json:"hole_points"`
		}
		readSyncCLIEvent(t, out, "sync_verified", &verified)
		if verified.Digest != len(names)-1 || verified.Points != 1 || verified.Holes != 1 {
			t.Fatalf("verification did not isolate the missing point: %+v", verified)
		}
		if got := syncCLIQuarantine(t, state); len(got) != 0 {
			t.Fatalf("audit created quarantine: %v", got)
		}
	})

	t.Run("quarantine", func(t *testing.T) {
		state := t.TempDir()
		out, code := storectlProcess(t, env, append(args, "--state", state)...)
		checkSyncCLIExit(t, out, code, 3, downsize.ErrSyncQuarantined.Error())
		quarantined := syncCLIQuarantine(t, state)
		if len(quarantined) != 1 || quarantined[0] != names[1] {
			t.Fatalf("unexpected quarantine: %v", quarantined)
		}
		path := filepath.Join(state, "quarantine.json")
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		targetService.SetTransferSources([]string{"127.0.0.1"})
		out, code = storectlProcess(t, env, "sync", "--resume", state, "--timeout=5s")
		checkSyncCLIExit(t, out, code, 3, downsize.ErrSyncQuarantined.Error())
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatalf("quarantine changed on resume: %s -> %s", before, after)
		}
	})

	t.Run("completed repair", func(t *testing.T) {
		targetService.SetTransferSources([]string{"127.0.0.1"})
		state := t.TempDir()
		out, code := storectlProcess(t, env, append(args, "--state", state)...)
		if code != 0 {
			t.Fatalf("sync exited %d: %s", code, out)
		}
		for _, name := range names {
			want, err := donor.Snapshot(t.Context(), name)
			if err != nil {
				t.Fatal(err)
			}
			got, err := target.Snapshot(t.Context(), name)
			if err != nil {
				t.Fatal(err)
			}
			if err := chunkstore.EqualSnapshots(want, got); err != nil {
				t.Fatal(name, err)
			}
		}
		before := sourceCounts(t, state)
		if before["verified/rows"] < 2 || before["copied/rows"] == 0 {
			t.Fatalf("fixture did not verify and repair: %v", before)
		}
		out, code = storectlProcess(t, env, "sync", "--resume", state, "--timeout=5s")
		if code != 0 {
			t.Fatalf("resume exited %d: %s", code, out)
		}
		var io struct {
			Timings []struct {
				Operation string `json:"operation"`
			} `json:"timings"`
		}
		readSyncCLIEvent(t, out, "sync_io", &io)
		for _, timing := range io.Timings {
			switch timing.Operation {
			case "copy", "digest", "fetch":
				t.Errorf("resume repeated completed %s I/O", timing.Operation)
			}
		}
		after := sourceCounts(t, state)
		for _, kind := range []string{"verified/rows", "copied/rows"} {
			if after[kind] != before[kind] {
				t.Errorf("resume repeated completed %s: %d -> %d", kind, before[kind], after[kind])
			}
		}
	})
}

func checkSyncCLIExit(t *testing.T, out string, code, wantCode int, verdict string) {
	t.Helper()
	done := strings.Index(out, `"event":"sync_done"`)
	io := strings.Index(out, `"event":"sync_io"`)
	lastLine := strings.LastIndex(strings.TrimSuffix(out, "\n"), "\n")
	if code != wantCode || done < 0 || io <= done || lastLine <= io || !strings.HasPrefix(out[lastLine+1:], verdict) {
		t.Fatalf("exit code %d, want %d with sync I/O emitted before %q:\n%s", code, wantCode, verdict, out)
	}
}

func readSyncCLIEvent(t *testing.T, out, event string, dst any) {
	t.Helper()
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, `"event":"`+event+`"`) {
			if err := json.Unmarshal([]byte(line), dst); err != nil {
				t.Fatalf("decode %s: %v", event, err)
			}
			return
		}
	}
	t.Fatalf("missing %s event:\n%s", event, out)
}

func syncCLIQuarantine(t *testing.T, state string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(state, "quarantine.json"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(data, &rows); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, row := range rows {
		names = append(names, row.Name)
	}
	return names
}
