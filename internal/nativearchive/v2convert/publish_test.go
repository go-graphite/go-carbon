package v2convert

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func densePublication(t *testing.T) materializer {
	t.Helper()
	m := materializer{
		plan: Plan{
			Group: "example/crash", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
			Stream: "fixture", Order: 7, Names: []string{"fixture.slots"},
		},
		parts: make(map[v2part.Scope]*partRows), remaining: 1 << 20,
	}
	key := v2part.Key{
		Group: m.plan.Group, Part: m.plan.Part, Metric: "fixture.slots",
		VShard: partsformat.Route("fixture.slots"),
	}
	for i := range int64(2) {
		key.BlockStart = i
		sample := sealrollup.Sample{Time: 60 + i*60, Bits: uint64(i) << 63}
		if _, err := m.add(key, sealrollup.EncodeRecord(sample, m.plan.Order), sample.Time, 1); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

func TestDensePublishCrashOrdering(t *testing.T) {
	if path := os.Getenv("DENSE_CRASH_DEST"); path != "" {
		target, err := strconv.Atoi(os.Getenv("DENSE_CRASH_STEP"))
		if err != nil {
			t.Fatal(err)
		}
		m := densePublication(t)
		_, err = m.publish(t.Context(), path, nil, DenseLayout, func(step publishStep) {
			if step == publishStep(target) {
				fmt.Printf("reached %d\n", step)
				if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
			}
		})
		t.Fatalf("publish escaped crash point: %v", err)
	}
	for _, tt := range []struct {
		name string
		step publishStep
	}{
		{"data-write", dataWritten},
		{"data-fsync", dataSynced},
		{"descriptor-fsync", descriptorSynced},
		{"stage-directory-fsync", stageSynced},
		{"rename", stageRenamed},
		{"parent-directory-fsync", parentSynced},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "sealed")
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDensePublishCrashOrdering$")
			cmd.Env = append(os.Environ(), "DENSE_CRASH_DEST="+dest, fmt.Sprintf("DENSE_CRASH_STEP=%d", tt.step))
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || !bytes.Contains(output, fmt.Appendf(nil, "reached %d\n", tt.step)) {
				t.Fatalf("expected a crash at %s: %v, %s", tt.name, err, output)
			}
			status, ok := exit.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("subprocess did not receive SIGKILL: %v", exit)
			}
			staged, err := filepath.Glob(filepath.Join(filepath.Dir(dest), ".v2convert-*"))
			if err != nil {
				t.Fatal(err)
			}
			if tt.step < stageRenamed {
				if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) || len(staged) != 1 {
					t.Fatalf("staging became visible: %v, staged %v", err, staged)
				}
				if info, err := os.Stat(filepath.Join(staged[0], "part-000000.sst")); err != nil || info.Size() == 0 {
					t.Fatalf("staged data missing: %v", err)
				}
				_, descErr := os.Stat(filepath.Join(staged[0], "part-000000.sst.descriptor"))
				if tt.step >= descriptorSynced && descErr != nil || tt.step < descriptorSynced && !errors.Is(descErr, os.ErrNotExist) {
					t.Fatalf("unexpected staged descriptor: %v", descErr)
				}
				m := densePublication(t)
				if _, err := m.publish(t.Context(), dest, nil, DenseLayout, nil); err != nil {
					t.Fatalf("retry after %s: %v", tt.name, err)
				}
			} else if len(staged) != 0 {
				t.Fatalf("staging directory survived rename: %v", staged)
			}
			verifyDensePublication(t, dest)
		})
	}
}

func verifyDensePublication(t *testing.T, dest string) {
	t.Helper()
	root, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := root.Stat("receipt.json"); err != nil {
		t.Fatal(err)
	}
	const part = "part-000000.sst"
	b, err := root.ReadFile(part + ".descriptor")
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(b)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	_, err = v2part.ScanDense(t.Context(), root, part, d, v2part.ReadPortable, func(v2part.Row) error {
		rows++
		return nil
	})
	if err != nil || rows != 2 {
		t.Fatalf("incomplete published pair: %d rows: %v", rows, err)
	}
}
