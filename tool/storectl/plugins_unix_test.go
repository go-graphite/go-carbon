//go:build unix

package main

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func TestPluginExecReplacesProcess(t *testing.T) {
	dir := t.TempDir()
	pluginScript(t, dir, "signal", `printf '%s\n' "$$"
kill -TERM "$$"`)
	t.Setenv("STORECTL_PLUGIN_PATH", dir)
	t.Setenv("PATH", "")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestPluginProcess$", "--", "signal")
	cmd.Env = append(os.Environ(), "STORECTL_TEST_PROCESS=1")
	out, err := cmd.Output()
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("expected signal exit, got %v (%s)", err, out)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGTERM {
		t.Fatalf("signal not preserved: %v", exit)
	}
	if strings.TrimSpace(string(out)) != strconv.Itoa(cmd.Process.Pid) {
		t.Fatalf("plugin PID %q differs from storectl PID %d", out, cmd.Process.Pid)
	}
}
