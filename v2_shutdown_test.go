package main

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/go-graphite/go-carbon/carbon"
)

func TestV2StopSignals(t *testing.T) {
	const childConfig = "GO_CARBON_TEST_V2_STOP_CONFIG"
	if path := os.Getenv(childConfig); path != "" {
		os.Args = []string{os.Args[0], "-config", path}
		main()
		return
	}
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGUSR2} {
		t.Run(sig.String(), func(t *testing.T) {
			root := t.TempDir()
			configPath := carbon.TestConfig(root)
			cfg, err := carbon.ReadConfig(configPath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := toml.Decode("[v2]\nenabled = true\nid-keys = true\n", cfg); err != nil {
				t.Fatal(err)
			}
			cfg.V2.Path = filepath.Join(root, "v2")
			cfg.V2.L0Dir = filepath.Join(root, "l0")
			cfg.V2.Producers, cfg.V2.Shards = 2, 2
			cfg.Whisper.DataDir = filepath.Join(root, "classic")
			cfg.Whisper.StoreDir = ""
			if err := os.Mkdir(cfg.Whisper.DataDir, 0700); err != nil {
				t.Fatal(err)
			}
			cfg.Udp.Enabled, cfg.Pickle.Enabled, cfg.Carbonlink.Enabled, cfg.Grpc.Enabled = false, false, false, false
			cfg.Buckyd.Enabled, cfg.Dump.Enabled, cfg.InputLog.Enabled = false, false, false
			cfg.Pprof.Enabled, cfg.Prometheus.Enabled = false, false
			cfg.Tcp.Enabled, cfg.Carbonserver.Enabled = true, true
			cfg.Tcp.Listen, cfg.Carbonserver.Listen = "127.0.0.1:0", "127.0.0.1:0"
			cfg.Carbonserver.Grpc.Enabled = false
			file, err := os.Create(configPath)
			if err != nil {
				t.Fatal(err)
			}
			writeErr := toml.NewEncoder(file).Encode(cfg)
			if closeErr := file.Close(); writeErr != nil || closeErr != nil {
				t.Fatalf("write config: %v, close: %v", writeErr, closeErr)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestV2StopSignals$")
			cmd.Env = append(os.Environ(), childConfig+"="+configPath)
			output, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = cmd.Stdout
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			var log strings.Builder
			ready := false
			scanner := bufio.NewScanner(output)
			for scanner.Scan() {
				line := scanner.Text()
				log.WriteString(line + "\n")
				if !ready && (strings.HasSuffix(line, "\tstarted") || strings.Contains(line, "\tstarted\t")) {
					ready = true
					if err := cmd.Process.Signal(sig); err != nil {
						t.Fatal(err)
					}
				}
			}
			if scanErr := scanner.Err(); scanErr != nil {
				t.Fatalf("scan daemon output: %v\n%s", scanErr, &log)
			}
			if err := cmd.Wait(); err != nil || !ready {
				t.Fatalf("daemon exit: %v, started=%v\n%s", err, ready, &log)
			}
			if _, err := os.Stat(cfg.V2.L0Dir); !os.IsNotExist(err) {
				t.Fatalf("shutdown left the L0 claim: %v", err)
			}
		})
	}
}
