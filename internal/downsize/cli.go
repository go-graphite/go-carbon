package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/downsize/ringplan"
)

// Main is the operator entrypoint. Legacy commands share these same planner,
// engine, journal, worker and transfer primitives.
func Main(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: storectl sync|rate|proof-reset [flags]; compatibility: plan|run|status|worker|config|compare|snapshot")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	handler, ok := commands[args[0]]
	if !ok {
		return errors.New("unknown storectl command; use storectl sync --help")
	}
	return handler(ctx, args[1:])
}

// commands is the single source of truth for dispatch and plugin exclusion.
var commands = map[string]func(context.Context, []string) error{
	"verify":         commandVerify,
	"proof-reset":    commandProofReset,
	"sync":           commandSync,
	"rate":           commandRate,
	"run":            commandRun,
	"capture-native": commandCaptureNative,
	"native-abandon": commandNativeAbandon,
	"bulk-eval":      commandBulkEval,
	"snapshot":       commandSnapshot,
	"config":         func(ctx context.Context, args []string) error { return commandConfigCompare("config", args) },
	"compare":        func(ctx context.Context, args []string) error { return commandConfigCompare("compare", args) },
	"plan":           commandPlan,
	"status":         commandStatus,
	"worker":         commandWorker,
}

// Commands returns the built-in command names in sorted order.
func Commands() []string {
	names := make([]string, 0, len(commands))
	for name := range commands {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// IsCommand reports whether name is a built-in command.
func IsCommand(name string) bool { _, ok := commands[name]; return ok }

func commandProofReset(ctx context.Context, args []string) error {
	return ProofResetMain(ctx, args)
}

func commandSync(ctx context.Context, args []string) error {
	return SyncMain(ctx, args)
}

func commandRate(ctx context.Context, args []string) error {
	return SyncRateMain(args, os.Stdout)
}

func commandRun(ctx context.Context, args []string) error {
	return MoveMain(args)
}

func commandCaptureNative(ctx context.Context, args []string) error {
	return NativeCaptureMain(ctx, args)
}

func commandNativeAbandon(ctx context.Context, args []string) error {
	return nativeAbandonMain(ctx, args, os.Stdout)
}

func commandBulkEval(ctx context.Context, args []string) error {
	return BulkEvalMain(args)
}

func commandSnapshot(ctx context.Context, args []string) error {
	return CopyMain(args)
}

func commandConfigCompare(name string, args []string) error {
	return ringplan.Main(append([]string{"--mode", name}, args...))
}

func commandPlan(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("resize plan", flag.ContinueOnError)
	from := flags.String("from", "", "native copy window start (Unix seconds or RFC3339)")
	until := flags.String("until", "", "native copy window end (exclusive)")
	spec := flags.String("spec", "", "current/desired members, hashes and target placements")
	out := flags.String("out", "", "committed local plan directory")
	apply := flags.Bool("apply", false, "write the committed plan; default only prints")
	workers := flags.Int("workers", min(4, runtime.GOMAXPROCS(0)), "parallel inventory readers")
	segment := flags.Int("segment-metrics", chunkstore.NativeMaxRangeNames, "names per plan stream segment; native ranges never exceed the receiver limit of 4096")
	names := flags.String("names", "", "plan exactly this byte-sorted unique name list (LC_ALL=C sort -u) from --source to --target instead of --spec")
	source := flags.String("source", "", "with --names: source buckyd origin, e.g. http://donor:4242")
	target := flags.String("target", "", "with --names: target buckyd origin")
	estimate := flags.Int64("estimated-bytes", ringplan.DefaultNamesEstimate, "with --names: estimated bytes PER NAME (not a total) that the importer batches by; at most 64 MiB")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *segment < 1 {
		return errors.New("--segment-metrics must be positive")
	}
	if *names != "" || *source != "" || *target != "" {
		if *spec != "" || *from != "" || *until != "" {
			return errors.New("--names plans exclude --spec and time windows")
		}
		if *estimate < 1 {
			return errors.New("--estimated-bytes must be positive")
		}
		manifest, err := ringplan.PlanNames(ctx, ringplan.NamesPlan{Names: *names, Source: *source, Target: *target, Out: *out, Apply: *apply, SegmentMetrics: *segment, EstimatedBytes: *estimate})
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(manifest)
	}
	window, err := parseNativeWindow(*from, *until)
	if err != nil {
		return err
	}
	manifest, err := ringplan.ResizeSegmented(ctx, *spec, *out, *apply, *workers, *segment, window)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(manifest)
}

func commandStatus(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("resize status", flag.ContinueOnError)
	plan := flags.String("plan", "", "plan directory")
	state := flags.String("state", "move-state.jsonl", "shared resume journal")
	if err := flags.Parse(args); err != nil {
		return err
	}
	return Status(*plan, *state, os.Stdout)
}

func commandWorker(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("resize worker", flag.ContinueOnError)
	var o workerOptions
	flags.StringVar(&o.Bind, "bind", "127.0.0.1:9080", "target worker management listener")
	flags.StringVar(&o.Target, "target", "", "desired physical member ID")
	flags.StringVar(&o.Directory, "directory", "", "fixed canonical staging directory on this host")
	flags.StringVar(&o.Preflight, "preflight", "", "target capacity/configuration preflight report")
	flags.StringVar(&o.Helper, "helper", "", "local host.py telemetry/read-isolation helper URL")
	flags.StringVar(&o.PIDFile, "pid-file", "", "publish worker PID for host telemetry")
	flags.StringVar(&o.TokenEnv, "token-env", "BUCKYD_TOKEN", "source admin JWT environment variable")
	flags.StringVar(&o.ControlEnv, "control-token-env", "MOVE_CONTROL_TOKEN", "worker/helper control secret environment variable")
	flags.BoolVar(&o.LocalLab, "local-lab", false, "loopback-only synthetic telemetry for local fixtures")
	if err := flags.Parse(args); err != nil {
		return err
	}
	return serveWorker(ctx, o)
}
