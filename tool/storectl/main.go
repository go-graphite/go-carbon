package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/internal/downsize"
	"github.com/go-graphite/go-carbon/internal/mergepass"
)

// BuildVersion may be set by release builds; source builds use Go's VCS stamp.
var BuildVersion string

func version() string {
	if BuildVersion != "" {
		return BuildVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		revision := ""
		dirty := false
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				revision = setting.Value
			}
			if setting.Key == "vcs.modified" {
				dirty = setting.Value == "true"
			}
		}
		if revision != "" {
			if dirty {
				revision += "-dirty"
			}
			return revision
		}
	}
	return "devel"
}

func main() {
	if code := runCLI(os.Args[1:]); code != 0 {
		os.Exit(code)
	}
}

func runCLI(args []string) int {
	mainCommands()
	if len(args) == 1 && args[0] == "--version" {
		fmt.Println("storectl", version())
		return 0
	}
	if err := run(args); err != nil && !errors.Is(err, flag.ErrHelp) {
		var exit *pluginExitError
		if errors.As(err, &exit) {
			return exit.code
		}
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, downsize.ErrSyncQuarantined) {
			return 3
		}
		if errors.Is(err, downsize.ErrSyncNotReady) {
			return 2
		}
		return 1
	}
	return 0
}

func upstreamCommands() map[string]func([]string) error {
	return map[string]func([]string) error{
		"serve-readonly": serveReadOnly,
		"maintain":       maintain,
		"inventory":      inventoryMain,
		"placement": func(args []string) error {
			if len(args) > 0 && strings.HasPrefix(args[0], "-") {
				return placement(args, os.Stdout)
			}
			return placementMain(args, os.Stdout)
		},
		"move": func(args []string) error {
			if len(args) > 0 && strings.HasPrefix(args[0], "-") {
				return moveAdmin(args, os.Stdout)
			}
			return moveMain(args, os.Stdout)
		},
		"move-stage":        func(args []string) error { return moveStage(args, os.Stdout) },
		"resize-plan":       func(args []string) error { return resizePlan(args, os.Stdout) },
		"native":            nativeMain,
		"verify-checkpoint": verifyPrometheusCheckpoint,
		"clone":             cloneMain,
		// A control write never publishes progress metrics.
		"rate":    func(args []string) error { return downsize.SyncRateMain(args, os.Stdout) },
		"merge":   mergepass.Main,
		"plugins": listPlugins,
	}
}

// commandSet resolves the compiled commands once, including clash warnings.
// Tests replace the registry without changing the downstream replacement file.
type commandSet struct {
	once     sync.Once
	loadSite func() map[string]func([]string) error
	main     map[string]func([]string) error
	site     map[string]func([]string) error
}

var commandRegistry = &commandSet{loadSite: siteCommands}

// mainCommands is also used to exclude built-ins from plugin discovery.
func mainCommands() map[string]func([]string) error {
	commandRegistry.once.Do(func() {
		commandRegistry.main = upstreamCommands()
		commandRegistry.site = make(map[string]func([]string) error)
		for name, handler := range commandRegistry.loadSite() {
			_, builtin := commandRegistry.main[name]
			if builtin || downsize.IsCommand(name) || name == "--version" {
				fmt.Fprintf(os.Stderr, "warning: ignoring site command %q: reserved by a built-in\n", name)
				continue
			}
			commandRegistry.main[name] = handler
			commandRegistry.site[name] = handler
		}
	})
	return commandRegistry.main
}

func siteCommandNames() []string {
	mainCommands()
	names := make([]string, 0, len(commandRegistry.site))
	for name := range commandRegistry.site {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func isBuiltin(name string) bool {
	_, ok := mainCommands()[name]
	return ok || downsize.IsCommand(name) || name == "--version"
}

func run(args []string) error {
	commands := mainCommands()
	if len(args) >= 2 && args[0] == "sync" && slices.Contains(args[1:], "--parts") {
		if len(args) >= 3 && args[1] == "--parts" && !strings.HasPrefix(args[2], "-") {
			return nativePartSyncMain(args[2:])
		}
		return partSyncMain(args[1:])
	}
	if len(args) > 0 {
		if handler, ok := commands[args[0]]; ok {
			return handler(args[1:])
		}
		if !downsize.IsCommand(args[0]) && validPluginName(args[0]) {
			if path := findPlugin(args[0]); path != "" {
				return runPlugin(path, args[1:])
			}
			err := downsize.MainWithMetrics(args, version())
			return fmt.Errorf("%w\nhint: searched for executable storectl-%s in STORECTL_PLUGIN_PATH and PATH", err, args[0])
		}
	}
	return downsize.MainWithMetrics(args, version())
}
