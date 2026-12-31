//go:build !unix

package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

func execPlugin(path string, args, env []string) error {
	cmd := exec.Command(path, args...)
	cmd.Env = env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return &pluginExitError{code: exit.ExitCode()}
	}
	return err
}

func pluginCommandName(filename string) string {
	if !strings.HasPrefix(filename, "storectl-") {
		return ""
	}
	if runtime.GOOS == "windows" {
		ext := filepath.Ext(filename)
		filename = strings.TrimSuffix(filename, ext)
	}
	return strings.TrimPrefix(filename, "storectl-")
}
