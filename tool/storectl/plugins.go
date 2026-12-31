package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

func validPluginName(name string) bool {
	if name == "" || name[0] == '-' {
		return false
	}
	for _, c := range name {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func pluginDirectories() []string {
	dirs := append(filepath.SplitList(os.Getenv("STORECTL_PLUGIN_PATH")), filepath.SplitList(os.Getenv("PATH"))...)
	for i, dir := range dirs {
		if dir == "" {
			dirs[i] = "."
		}
	}
	return dirs
}

func executablePlugin(dir, name string) string {
	// Make paths absolute so LookPath cannot silently search PATH or reject a
	// deliberately configured relative directory through exec.ErrDot.
	path, err := filepath.Abs(filepath.Join(dir, "storectl-"+name))
	if err != nil {
		return ""
	}
	found, err := exec.LookPath(path)
	if err != nil {
		return ""
	}
	return found
}

func findPlugin(name string) string {
	for _, dir := range pluginDirectories() {
		if path := executablePlugin(dir, name); path != "" {
			return path
		}
	}
	return ""
}

func listPlugins(args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("usage: storectl plugins")
	}
	if names := siteCommandNames(); len(names) != 0 {
		fmt.Fprintln(os.Stdout, "Site commands (compiled in):")
		for _, name := range names {
			fmt.Fprintln(os.Stdout, name)
		}
		fmt.Fprintln(os.Stdout, "\nPlugins:")
	}
	seen := make(map[string]bool)
	for _, dir := range pluginDirectories() {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			name := pluginCommandName(entry.Name())
			if !validPluginName(name) {
				continue
			}
			path := executablePlugin(dir, name)
			if path == "" {
				continue
			}
			suffix := ""
			if isBuiltin(name) {
				suffix = "\t(shadowed by built-in)"
			} else if seen[name] {
				suffix = "\t(shadowed)"
			}
			fmt.Fprintf(os.Stdout, "%s\t%s%s\n", name, path, suffix)
			seen[name] = true
		}
	}
	return nil
}

var launchPlugin = execPlugin

func runPlugin(path string, args []string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	env := os.Environ()
	for i := 0; i < len(env); {
		key, _, _ := strings.Cut(env[i], "=")
		if key == "STORECTL" || (runtime.GOOS == "windows" && strings.EqualFold(key, "STORECTL")) {
			env = append(env[:i], env[i+1:]...)
		} else {
			i++
		}
	}
	env = append(env, "STORECTL="+self)
	return launchPlugin(path, args, env)
}

// Used by the subprocess fallback on platforms without exec(2).
type pluginExitError struct{ code int }

func (e *pluginExitError) Error() string { return fmt.Sprintf("plugin exited with status %d", e.code) }
