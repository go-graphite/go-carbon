package v2daemon

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2core"
)

// l0Publication observes actual run-file renames without polling the directory.
type l0Publication chan struct{}

func (p l0Publication) stage(stage string) {
	if stage == "l0-renamed" {
		select {
		case p <- struct{}{}:
		default:
		}
	}
}

func (p l0Publication) wait(t *testing.T, owners int) {
	t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for range owners {
		select {
		case <-p:
		case <-timeout.C:
			t.Fatal("L0 run files were not published")
		}
	}
}

func TestSealIntervalSIGKILLUnsealedReplay(t *testing.T) {
	cfg := restartConfig(3)
	cfg.Shards = 1
	// This test kills after pending publication and before a seal. A seal
	// deadline is a failure mode here, so leave it outside the test budget.
	cfg.SealInterval = time.Hour
	cfg.PublishInterval = time.Millisecond
	if root := os.Getenv("V2_SEAL10_CRASH_ROOT"); root != "" {
		published := make(l0Publication, cfg.Shards)
		s, err := openWithHooks(root, cfg, v2core.Hooks{Stage: published.stage})
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Producers[0].AppendApplications(restartApps(t, 0, 20)); err != nil {
			t.Fatal(err)
		}
		// Drain hands the rows to core without a seal; the next publication
		// writes them to an L0 run file.
		if err = s.Producers[0].Drain(); err != nil {
			t.Fatal(err)
		}
		published.wait(t, 1)
		files, err := filepath.Glob(filepath.Join(root, "placement-group-00000001", "core", "owner-000", "l0", "l0-*[0-9]"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no L0 run file: %v", err)
		}
		if s.Core.Observe().Seals != 0 {
			t.Fatal("already sealed")
		}
		fmt.Println("UNSEALED_DURABLE")
		select {}
	}
	root := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSealIntervalSIGKILLUnsealedReplay$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "V2_SEAL10_CRASH_ROOT="+root)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	ready := make(chan bool, 1)
	go func() {
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if scan.Text() == "UNSEALED_DURABLE" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("child failed")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("child timeout")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	begin := time.Now()
	s, err := Open(root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t.Logf("unsealed L0 load %s", time.Since(begin))
	checkRestartOracle(t, s, restartApps(t, 0, 20), 3)
}
