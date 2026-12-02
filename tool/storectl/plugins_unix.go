//go:build unix

package main

import (
	"strings"
	"syscall"
)

func execPlugin(path string, args, env []string) error {
	return syscall.Exec(path, append([]string{path}, args...), env)
}

func pluginCommandName(filename string) string {
	if !strings.HasPrefix(filename, "storectl-") {
		return ""
	}
	return strings.TrimPrefix(filename, "storectl-")
}
