package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/downsize"
)

func overrideSiteCommands(t *testing.T, commands map[string]func([]string) error) {
	t.Helper()
	previous := commandRegistry
	commandRegistry = &commandSet{loadSite: func() map[string]func([]string) error { return commands }}
	t.Cleanup(func() { commandRegistry = previous })
}

func captureCommandOutput(t *testing.T, run func()) (string, string) {
	t.Helper()
	dir := t.TempDir()
	stdout, err := os.CreateTemp(dir, "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer stdout.Close()
	stderr, err := os.CreateTemp(dir, "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer stderr.Close()
	oldOut, oldErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = stdout, stderr
	defer func() { os.Stdout, os.Stderr = oldOut, oldErr }()
	run()
	out, err := os.ReadFile(stdout.Name())
	if err != nil {
		t.Fatal(err)
	}
	warnings, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(out), string(warnings)
}

func TestSiteCommandRunsWithArgs(t *testing.T) {
	wantArgs := []string{"two words", "", "--flag=x", "$(literal)"}
	wantErr := errors.New("site command failed")
	var gotArgs []string
	overrideSiteCommands(t, map[string]func([]string) error{
		"site-example": func(args []string) error {
			gotArgs = args
			return wantErr
		},
	})
	if err := run(append([]string{"site-example"}, wantArgs...)); !errors.Is(err, wantErr) {
		t.Fatalf("error=%v; want %v", err, wantErr)
	}
	if !reflect.DeepEqual(gotArgs, wantArgs) || !isBuiltin("site-example") {
		t.Fatalf("args=%q; want %q; built-in=%v", gotArgs, wantArgs, isBuiltin("site-example"))
	}
}

func TestSiteCommandClashes(t *testing.T) {
	t.Setenv("STORECTL_PLUGIN_PATH", t.TempDir())
	t.Setenv("PATH", "")
	for _, name := range []string{"plugins", "sync", "--version"} {
		t.Run(name, func(t *testing.T) {
			called := false
			overrideSiteCommands(t, map[string]func([]string) error{
				name: func([]string) error { called = true; return nil },
			})
			_, warnings := captureCommandOutput(t, func() {
				if !isBuiltin(name) {
					t.Errorf("%q is not built-in", name)
				}
				if names := siteCommandNames(); len(names) != 0 {
					t.Errorf("clashing command listed: %q", names)
				}
				args := []string{name}
				if name == "sync" {
					args = append(args, "--help")
				}
				if name == "--version" {
					if _, ok := mainCommands()[name]; ok {
						t.Error("site command replaced --version")
					}
					return
				}
				if err := run(args); err != nil && !errors.Is(err, flag.ErrHelp) {
					t.Errorf("built-in returned %v", err)
				}
			})
			want := "warning: ignoring site command \"" + name + "\": reserved by a built-in\n"
			if called || strings.Count(warnings, want) != 1 || strings.Count(warnings, "warning:") != 1 {
				t.Fatalf("site called=%v; warnings=%q; want one %q", called, warnings, want)
			}
		})
	}
}

func TestPluginCannotShadowSiteCommand(t *testing.T) {
	rejectPluginExecution(t)
	dir := t.TempDir()
	path := pluginScript(t, dir, "site-example", "echo PLUGIN_SHADOWED_SITE; exit 97")
	t.Setenv("STORECTL_PLUGIN_PATH", dir)
	t.Setenv("PATH", "")
	overrideSiteCommands(t, map[string]func([]string) error{
		"site-example": func(args []string) error {
			fmt.Printf("site args=%q\n", args)
			return nil
		},
		"another-site": func([]string) error { return nil },
	})
	out, code := storectlInProcess(t, "site-example", "two words", "", "--flag=x")
	if code != 0 || out != "site args=[\"two words\" \"\" \"--flag=x\"]\n" {
		t.Fatalf("site dispatch: code=%d output=%q", code, out)
	}
	out, code = storectlInProcess(t, "plugins")
	want := "Site commands (compiled in):\nanother-site\nsite-example\n\nPlugins:\nsite-example\t" + path + "\t(shadowed by built-in)\n"
	if code != 0 || out != want {
		t.Fatalf("listing: code=%d output=%q; want %q", code, out, want)
	}
}

func TestEmptySiteCommands(t *testing.T) {
	if commands := siteCommands(); len(commands) != 0 {
		t.Fatalf("upstream site commands=%v; want empty", commands)
	}
	overrideSiteCommands(t, nil)
	t.Setenv("STORECTL_PLUGIN_PATH", t.TempDir())
	t.Setenv("PATH", "")
	out, warnings := captureCommandOutput(t, func() {
		if len(mainCommands()) != len(upstreamCommands()) {
			t.Error("empty site set changed main commands")
		}
		for _, name := range downsize.Commands() {
			if !isBuiltin(name) {
				t.Errorf("lost built-in %q", name)
			}
		}
		if isBuiltin("site-example") {
			t.Error("unexpected site command")
		}
		if err := run([]string{"plugins"}); err != nil {
			t.Error(err)
		}
		if err := run(nil); err == nil || err.Error() != downsize.Main(nil).Error() {
			t.Errorf("empty usage changed: %v", err)
		}
	})
	if out != "" || warnings != "" {
		t.Fatalf("empty site set changed output: stdout=%q stderr=%q", out, warnings)
	}
}
