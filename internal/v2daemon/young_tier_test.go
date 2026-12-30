package v2daemon

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2read"
)

func TestYoungTierKillRecovery(t *testing.T) {
	t.Setenv("CORE_MERGE_WORKERS", "0")
	old := v2part.IDKeys.Swap(true)
	t.Cleanup(func() { v2part.IDKeys.Store(old) })

	const seals = 17 // ForceMerge selects a sixteen-seal prefix, leaving one young seal.
	apps := restartApps(t, 0, seals)
	single, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{
		Name: "replay.1", Group: "test",
		Config: sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 120}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(apps); i += 2 {
		apps[i].Policy = single
	}
	apps[seals-1].Points[1].Timestamp = apps[0].Points[0].Timestamp
	apps[seals-1].Points[1].Value = 99
	open := func(root string, bytes uint64, stage func(string)) (*Store, *v2read.Reader) {
		t.Helper()
		reader, err := v2read.New(1, 16<<20, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		reader.Identities = &v2core.PolicyCatalog{}
		cfg := l0Config()
		cfg.YoungPartBytes = bytes
		cfg.Hooks = v2core.Hooks{IDKeys: true, Identities: reader.Identities, PublishPending: reader.PublishPending,
			Stage: stage, Now: func() time.Time { return time.Unix(1, 0) }}
		store, err := Open(root, cfg)
		if err != nil {
			reader.Close()
			t.Fatal(err)
		}
		return store, reader
	}
	appendSeals := func(store *Store) {
		t.Helper()
		p := store.Producers[0]
		for _, app := range apps {
			if err := p.AppendApplications([]Application{app}); err != nil {
				t.Fatal(err)
			}
			if err := p.Drain(); err != nil {
				t.Fatal(err)
			}
			if err := store.Core.AppendBatches(0, nil, p.cursor, true); err != nil {
				t.Fatal(err)
			}
		}
	}
	closeStore := func(store *Store, reader *v2read.Reader) {
		t.Helper()
		reader.Close()
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	render := func(reader *v2read.Reader) []uint64 {
		t.Helper()
		ctx := context.Background()
		names := []string{"replay.0", "replay.1"}
		if got, err := reader.Names(ctx); err != nil || !slices.Equal(got, names) {
			t.Fatalf("discover %v: %v", got, err)
		}
		var bits []uint64
		for _, start := range []int64{9990, 9800} {
			for _, name := range names {
				err := reader.FetchMany(ctx, []string{name}, start, 10020, 10025, func(_ string, series *v2read.Series) error {
					if series == nil {
						return fmt.Errorf("missing series %s", name)
					}
					bits = append(bits, uint64(series.From), uint64(series.Until), uint64(series.Step))
					for _, value := range series.Values {
						bits = append(bits, math.Float64bits(value))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		return bits
	}
	if root := os.Getenv("V2_YOUNG_KILL_ROOT"); root != "" {
		cut := os.Getenv("V2_YOUNG_KILL_STAGE")
		published := 0
		store, _ := open(root, 1<<20, func(stage string) {
			if stage == "young-published" {
				published++
			}
			if stage == cut && published == seals {
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
				select {}
			}
		})
		appendSeals(store)
		if got := store.Core.DurableFrontier(0); got != 0 {
			t.Fatalf("young publication advanced durable frontier to %d", got)
		}
		n, err := store.Core.ForceMerge()
		t.Fatalf("missed crash stage %q after %d young publications and %d merges: %v", cut, published, n, err)
	}

	control, reader := open(t.TempDir(), 0, nil)
	appendSeals(control)
	want := render(reader)
	closeStore(control, reader)
	if len(want) < 20 {
		t.Fatal("empty render oracle")
	}
	for _, test := range []struct {
		stage string
		files int
	}{
		{"young-published", seals},
		{"young-output-written", seals},
		{"young-output-installed", seals},
		{"young-l0-retired", 1},
	} {
		t.Run(test.stage, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestYoungTierKillRecovery$")
			cmd.Env = append(os.Environ(), "V2_YOUNG_KILL_ROOT="+root, "V2_YOUNG_KILL_STAGE="+test.stage)
			out, err := cmd.CombinedOutput()
			if !killedBySIGKILL(err) {
				t.Fatalf("child did not reach %s: %v\n%s", test.stage, err, out)
			}
			files, err := filepath.Glob(filepath.Join(root, "*", "core", "owner-*", "l0", "l0-*[0-9]"))
			if err != nil || len(files) != test.files {
				t.Fatalf("L0 file count %d, want %d: %v", len(files), test.files, err)
			}
			for pass := range 2 {
				// Reopen with the option disabled, exercising the normal L0
				// replay path and the persisted covered prefix on the first pass.
				store, reader := open(root, 0, nil)
				if got := render(reader); !slices.Equal(got, want) {
					t.Fatalf("restart %d changed the raw or coarse render", pass+1)
				}
				closeStore(store, reader)
			}
		})
	}
}
