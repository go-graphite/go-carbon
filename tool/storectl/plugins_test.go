package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/downsize"
)

func TestPluginProcess(_ *testing.T) {
	if os.Getenv("STORECTL_TEST_PROCESS") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
			main()
			os.Exit(0)
		}
	}
	os.Exit(99)
}

func pluginScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell fixture requires Unix")
	}
	path := filepath.Join(dir, "storectl-"+name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0755); err != nil {
		t.Fatal(err)
	}
	return path
}

func storectlProcess(t *testing.T, env []string, args ...string) (string, int) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, append([]string{"-test.run=^TestPluginProcess$", "--"}, args...)...)
	cmd.Env = append(append(os.Environ(), "STORECTL_TEST_PROCESS=1"), env...)
	cmd.Stdin = strings.NewReader("input\n")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return string(out), exit.ExitCode()
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(out), 0
}

// Exercise CLI dispatch and exit status without replacing the test process if
// a rejection or precedence check fails and tries to start a plugin.
func rejectPluginExecution(t *testing.T) {
	t.Helper()
	previous := launchPlugin
	launchPlugin = func(path string, _, _ []string) error {
		t.Errorf("unexpected plugin launch: %s", path)
		return &pluginExitError{code: 97}
	}
	t.Cleanup(func() { launchPlugin = previous })
}

func storectlInProcess(t *testing.T, args ...string) (string, int) {
	t.Helper()
	var code int
	out, stderr := captureCommandOutput(t, func() { code = runCLI(args) })
	return out + stderr, code
}

func TestPluginDispatch(t *testing.T) {
	t.Parallel()
	for _, location := range []string{"STORECTL_PLUGIN_PATH", "PATH"} {
		t.Run(location, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			pluginScript(t, dir, "example", `printf 'arg=<%s>\n' "$@"
printf 'self=<%s> env=<%s>\n' "$STORECTL" "$EXAMPLE_ENV"
read -r line
printf 'stdin=<%s>\n' "$line"
printf 'stderr\n' >&2
exit 37`)
			env := []string{"STORECTL_PLUGIN_PATH=", "PATH=", "EXAMPLE_ENV=unchanged", "STORECTL=stale", location + "=" + dir}
			out, code := storectlProcess(t, env, "example", "two words", "", "--flag=x", "$(literal)")
			exe, _ := os.Executable()
			want := "arg=<two words>\narg=<>\narg=<--flag=x>\narg=<$(literal)>\nself=<" + exe + "> env=<unchanged>\nstdin=<input>\nstderr\n"
			if code != 37 || out != want {
				t.Fatalf("code=%d output=%q; want %q", code, out, want)
			}
		})
	}
}

func TestPluginBuiltinsWin(t *testing.T) {
	rejectPluginExecution(t)
	dir := t.TempDir()
	t.Setenv("STORECTL_PLUGIN_PATH", dir)
	t.Setenv("PATH", "")
	names := append(downsize.Commands(), "--version")
	for name := range mainCommands() {
		names = append(names, name)
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			pluginScript(t, dir, name, "echo PLUGIN_SHADOWED_BUILTIN; exit 97")
			out, code := storectlInProcess(t, name, "--help")
			if code == 97 || strings.Contains(out, "PLUGIN_SHADOWED_BUILTIN") {
				t.Fatalf("plugin shadowed %s: %s", name, out)
			}
		})
	}
}

func TestPluginInvalidNames(t *testing.T) {
	rejectPluginExecution(t)
	dir := t.TempDir()
	t.Setenv("STORECTL_PLUGIN_PATH", dir)
	t.Setenv("PATH", dir)
	for _, name := range []string{"-bad", "Upper", "under_score", ".hidden", "bad.name", "bad name", "", "../escape", "a/b", `a\b`} {
		if !strings.ContainsAny(name, `/\`) {
			pluginScript(t, dir, name, "echo INVALID_PLUGIN; exit 97")
		}
		out, code := storectlInProcess(t, name)
		if code != 1 || strings.Contains(out, "INVALID_PLUGIN") {
			t.Fatalf("invalid %q: code=%d output=%q", name, code, out)
		}
	}
}

func TestPluginMissing(t *testing.T) {
	rejectPluginExecution(t)
	t.Setenv("STORECTL_PLUGIN_PATH", t.TempDir())
	t.Setenv("PATH", "")
	old := downsize.Main([]string{"missing"})
	out, code := storectlInProcess(t, "missing")
	want := old.Error() + "\nhint: searched for executable storectl-missing in STORECTL_PLUGIN_PATH and PATH\n"
	if code != 1 || out != want {
		t.Fatalf("code=%d output=%q; want %q", code, out, want)
	}
}

func TestPluginListingAndPrecedence(t *testing.T) {
	first, second, pathDir := t.TempDir(), t.TempDir(), t.TempDir()
	p1 := pluginScript(t, first, "example", "echo first")
	p2 := pluginScript(t, second, "example", "echo second")
	p3 := pluginScript(t, pathDir, "other", "echo other")
	builtin := pluginScript(t, first, "sync", "echo shadow")
	pluginScript(t, first, "Upper", "echo invalid")
	if err := os.WriteFile(filepath.Join(first, "storectl-disabled"), []byte("disabled"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(first, "storectl-directory"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STORECTL_PLUGIN_PATH", first+string(os.PathListSeparator)+second)
	t.Setenv("PATH", pathDir)
	out, code := storectlProcess(t, nil, "example")
	if code != 0 || out != "first\n" {
		t.Fatalf("precedence: %d %q", code, out)
	}
	rejectPluginExecution(t)
	out, code = storectlInProcess(t, "plugins")
	for _, want := range []string{"example\t" + p1, "example\t" + p2 + "\t(shadowed)", "other\t" + p3, "sync\t" + builtin + "\t(shadowed by built-in)"} {
		if !strings.Contains(out, want) {
			t.Errorf("listing missing %q in %q", want, out)
		}
	}
	if code != 0 || strings.Contains(out, "disabled") || strings.Contains(out, "Upper") || strings.Contains(out, "directory") {
		t.Fatalf("listing: %d %q", code, out)
	}
}

func TestValidPluginName(t *testing.T) {
	for _, name := range []string{"example", "0", "example-2", "a-"} {
		if !validPluginName(name) {
			t.Errorf("valid name rejected: %q", name)
		}
	}
	for _, name := range []string{"", "-bad", "Upper", "under_score", ".hidden", "bad.name", "bad name", "../escape", "a/b", `a\b`, "name\n"} {
		if validPluginName(name) {
			t.Errorf("invalid name accepted: %q", name)
		}
	}
}
