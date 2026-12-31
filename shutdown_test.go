package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/prom"
)

const (
	testDaemonEnv       = "GO_CARBON_TEST_DAEMON"
	testDaemonBinaryEnv = "GO_CARBON_TEST_DAEMON_BINARY"
)

const shutdownTestConfig = `
[common]
user = ""

[whisper]
enabled = false

[tcp]
enabled = false

[udp]
enabled = false

[pickle]
enabled = false

[grpc]
enabled = false

[carbonlink]
enabled = false

[[logging]]
file = "stderr"
level = "info"
encoding = "json"
`

func TestReadOnlySIGTERM(t *testing.T) {
	endpoint := s3fixture.Open(t, "testdata/read-only-blocks")
	cache := t.TempDir()
	config := writeShutdownTestConfig(t, shutdownTestConfig+fmt.Sprintf(`
[carbonserver]
enabled = true
listen = "127.0.0.1:0"

[v2]
enabled = true
prom-read-only = true

[v2.prom-history.tenants.example.s3]
bucket = "examples"
prefix = "archive"
region = "us-east-1"
endpoint = %q
path-style = true
cache-dir = %q
header-cache-bytes = 65536
index-sections-cache-bytes = 65536
`, endpoint.Client.Endpoint, cache))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()

	_, stop := startShutdownTestDaemon(t, ctx, config)
	cache = filepath.Join(cache, "mimirblocks-v1")
	glob := func(pattern string) []string {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(cache, pattern))
		if err != nil {
			t.Fatal(err)
		}
		return files
	}
	var sidecar string
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if files := glob("*.sections"); len(files) == 1 {
			sidecar = files[0]
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("index sections were not published")
		case <-tick.C:
		}
	}
	checkSidecar := func() os.FileInfo {
		t.Helper()
		if files := glob(".sections-tmp-*"); len(files) != 0 {
			t.Fatalf("temporary index sections remain: %v", files)
		}
		info, err := os.Stat(sidecar)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}

	if err := stop(); err != nil {
		t.Fatalf("read-only SIGTERM: %v", err)
	}
	first := checkSidecar()

	addr, stop := startShutdownTestDaemon(t, ctx, config)
	checkRestoredSections(t, ctx, addr, endpoint)
	if err := stop(); err != nil {
		t.Fatalf("read-only SIGTERM after restart: %v", err)
	}
	if second := checkSidecar(); !os.SameFile(first, second) || !first.ModTime().Equal(second.ModTime()) {
		t.Fatal("restart replaced the retained index sections")
	}
}

// A label-values query reads the postings table from the sidecar or fetches
// the index from the bucket. The page caches are disabled in this test.
func checkRestoredSections(t *testing.T, ctx context.Context, addr string, endpoint *s3fixture.Endpoint) {
	t.Helper()
	request := prom.EncodeSelectRequest(prom.SelectRequest{
		Tenant: "example", Start: 0, End: math.MaxInt64, Label: "__name__",
	})
	var want bytes.Buffer
	if err := promwire.WriteLabelResponse(ctx, &want, []string{"sample"}); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/prom/v1/label_values", bytes.NewReader(request))
		if err != nil {
			t.Fatal(err)
		}
		before := endpoint.IndexGets.Load()
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(got, want.Bytes()) {
			t.Fatalf("label values: status %d, body %q, err %v", resp.StatusCode, got, err)
		}
		if endpoint.IndexGets.Load() == before {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("restart did not serve label values from the retained sections")
		case <-tick.C:
		}
	}
}

func TestClassicSIGTERM(t *testing.T) {
	for name, v2 := range map[string]string{
		"no v2":       "",
		"v2 disabled": "\n[v2]\nenabled = false\n",
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			_, stop := startShutdownTestDaemon(t, ctx, writeShutdownTestConfig(t, shutdownTestConfig+v2))
			var exit *exec.ExitError
			err := stop()
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
				t.Fatalf("classic SIGTERM: got %v, want termination by signal", err)
			}
		})
	}
}

func writeShutdownTestConfig(t *testing.T, config string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "carbon.conf")
	if err := os.WriteFile(name, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	return name
}

func startShutdownTestDaemon(t *testing.T, ctx context.Context, config string) (string, func() error) {
	t.Helper()
	log, err := os.Create(filepath.Join(t.TempDir(), "daemon.log"))
	if err != nil {
		t.Fatal(err)
	}
	binary := os.Getenv(testDaemonBinaryEnv)
	if binary == "" {
		binary = os.Args[0]
	}
	cmd := exec.CommandContext(ctx, binary, "-config", config)
	cmd.Env = append(os.Environ(), testDaemonEnv+"=1", "GORACE=atexit_sleep_ms=0",
		"AWS_ACCESS_KEY_ID=example", "AWS_SECRET_ACCESS_KEY=example", "AWS_SESSION_TOKEN=")
	cmd.Stdout, cmd.Stderr = log, log
	err = cmd.Start()
	_ = log.Close()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("daemon pid = %d", cmd.Process.Pid)
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-done
		if t.Failed() {
			output, _ := os.ReadFile(log.Name())
			t.Logf("daemon output:\n%s", output)
		}
	})
	stop := func() error {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			return err
		}
		<-done
		return exitErr
	}

	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		output, err := os.ReadFile(log.Name())
		if err != nil {
			t.Fatal(err)
		}
		lines := bufio.NewScanner(bytes.NewReader(output))
		for lines.Scan() {
			var entry struct {
				Message string `json:"message"`
				Addr    string `json:"carbonserver_addr"`
			}
			if json.Unmarshal(lines.Bytes(), &entry) == nil && entry.Message == "started" {
				return entry.Addr, stop
			}
		}
		select {
		case <-done:
			t.Fatalf("daemon exited before startup: %v", exitErr)
		case <-ctx.Done():
			t.Fatal("daemon did not start")
		case <-tick.C:
		}
	}
}
