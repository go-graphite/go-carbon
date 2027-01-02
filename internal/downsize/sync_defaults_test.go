package downsize

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

//go:embed sync_cli.go
var syncCLISource string

// spec: Without overrides, sync requests at most 64 streams, reports progress between once per minute and once every two minutes, and keeps READY work opt-in.
func TestPerfSyncCommandDefaults(t *testing.T) {
	t.Parallel()
	cfg := filepath.Join(t.TempDir(), "go-carbon.conf")
	if err := os.WriteFile(cfg, []byte("[buckyd]\nauth-jwt-secret-file = \"/some/where/secret\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := parseSyncCommand(syncCLIArgs(t, "--config", cfg))
	if err != nil {
		t.Fatal(err)
	}
	if c.copy.streams < 1 || c.copy.streams > 64 || c.copy.progressInterval < time.Minute || c.copy.progressInterval > 2*time.Minute || !c.ready.noReady || c.jwtSecret != "/some/where/secret" || c.explicit["streams"] {
		t.Fatalf("defaults: streams=%d progress=%s noReady=%v jwt=%s", c.copy.streams, c.copy.progressInterval, c.ready.noReady, c.jwtSecret)
	}
	c, err = parseSyncCommand(syncCLIArgs(t, "--config", filepath.Join(t.TempDir(), "missing.conf")))
	if err != nil || c.jwtSecret != hostJWTSecretPath {
		t.Fatalf("fallback: %v %q", err, c.jwtSecret)
	}
	empty := filepath.Join(t.TempDir(), "empty.conf")
	if err := os.WriteFile(empty, []byte("[common]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, _ := defaultJWTSecretPath(empty, t.TempDir()); got != hostJWTSecretPath {
		t.Fatal(got)
	}
}

// spec: Resuming with an implicit 2-stream verification budget still gives a donor 8 copy streams when it advertises 8 slots and the target advertises 16.
func TestPerfResumeDonorCopyBudgets(t *testing.T) {
	t.Parallel()
	command, err := parseSyncCommand(syncCLIArgs(t, "--jwt-secret", "/test/secret"))
	if err != nil {
		t.Fatal(err)
	}
	command.config.Flags["streams"] = "2"
	if err := command.saveConfig(); err != nil {
		t.Fatal(err)
	}
	resumed, err := parseSyncCommand([]string{"--resume", command.sync.state})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.copy.streams != 2 || resumed.explicit["streams"] {
		t.Fatalf("saved streams = %d, explicit = %t; want 2 implicit", resumed.copy.streams, resumed.explicit["streams"])
	}
	if budget := min(defaultSyncStreams, defaultCopyStreams(8, 16)); budget != 8 {
		t.Fatalf("donor copy budget = %d, want 8", budget)
	}

	files := token.NewFileSet()
	source, err := parser.ParseFile(files, "sync_cli.go", syncCLISource, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var prepare *ast.FuncLit
	ast.Inspect(source, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && len(call.Args) == 6 {
			if fn, ok := call.Fun.(*ast.Ident); ok && fn.Name == "runSyncReadyPrepared" {
				prepare, _ = call.Args[4].(*ast.FuncLit)
				return false
			}
		}
		return true
	})
	if prepare == nil {
		t.Fatal("missing the CLI preparation callback")
	}
	var rendered bytes.Buffer
	if err := format.Node(&rendered, files, prepare.Body); err != nil {
		t.Fatal(err)
	}
	body := strings.Join(strings.Fields(rendered.String()), " ")
	if !strings.Contains(body, `if !c.explicit["streams"] { requested = defaultSyncStreams }`) ||
		!strings.Contains(body, `budget := defaultCopyStreams(status.MaxTransfers, target.MaxTransfers) if requested > 0 { budget = min(requested, budget) } c.live.sourceStreams[host] = budget`) {
		t.Fatal("CLI preparation must cap each donor by the implicit default request, not the saved 2-stream budget")
	}
}

// Without --config the secret comes from the running go-carbon's -config.
func TestSyncJWTSecretFromRunningGoCarbon(t *testing.T) {
	t.Parallel()
	dir, proc := t.TempDir(), t.TempDir()
	cfg := filepath.Join(dir, "candidate.conf")
	if err := os.WriteFile(cfg, []byte("[buckyd]\nauth-jwt-secret-file = \"/run/secret\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for pid, argv := range map[string]string{
		"7":    "/usr/bin/storectl\x00-config\x00/nope\x00",
		"40":   "/opt/go-carbon/go-carbon-canary\x00--config=" + filepath.Join(dir, "absent.conf") + "\x00",
		"42":   "/opt/go-carbon/go-carbon\x00-config\x00" + cfg + "\x00",
		"self": "/opt/go-carbon/go-carbon\x00-config=/nope\x00",
	} {
		if err := os.MkdirAll(filepath.Join(proc, pid), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(proc, pid, "cmdline"), []byte(argv), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if got := runningGoCarbonConfigs(proc); len(got) != 2 || got[0] != filepath.Join(dir, "absent.conf") || got[1] != cfg {
		t.Fatalf("running configs %q", got)
	}
	if secret, from := defaultJWTSecretPath("", proc); secret != "/run/secret" || from != cfg {
		t.Fatalf("secret %q from %q", secret, from)
	}
	// An explicit --config is the only candidate.
	if secret, from := defaultJWTSecretPath(filepath.Join(dir, "missing.conf"), proc); secret != hostJWTSecretPath || from != "" {
		t.Fatalf("explicit config: secret %q from %q", secret, from)
	}
}

func TestSyncReadyFlagOptsIn(t *testing.T) {
	t.Parallel()
	c, err := parseSyncCommand(syncCLIArgs(t, "--ready"))
	if err != nil || c.ready.noReady {
		t.Fatalf("--ready: %v noReady=%v", err, c.ready.noReady)
	}
	if _, err := parseSyncCommand(syncCLIArgs(t, "--no-ready")); err == nil {
		t.Fatal("--no-ready should be removed")
	}
}

func TestSyncResumeLegacyNoReadyFlag(t *testing.T) {
	t.Parallel()
	for _, saved := range []string{"true", "false"} {
		c, err := parseSyncCommand(syncCLIArgs(t, "--streams", "2", "--jwt-secret", "/test/secret"))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.saveConfig(); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(c.sync.state, "config.json")
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var cfg map[string]any
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Fatal(err)
		}
		flags := cfg["flags"]
		if flags == nil {
			flags = cfg["Flags"]
		}
		m := flags.(map[string]any)
		delete(m, "ready")
		m["no-ready"] = saved
		data, _ = json.Marshal(cfg)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		r, err := parseSyncCommand([]string{"--resume", c.sync.state})
		if err != nil {
			t.Fatalf("no-ready=%s: %v", saved, err)
		}
		if want := saved == "true"; r.ready.noReady != want {
			t.Fatalf("no-ready=%s: noReady=%v", saved, r.ready.noReady)
		}
	}
}
