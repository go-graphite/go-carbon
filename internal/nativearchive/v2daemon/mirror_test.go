package v2daemon

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"syscall"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
)

const shadowTestName = "fixture.daemon"

var shadowTestPoints = []v2recv.Point{
	{Name: shadowTestName, Point: points.Point{Timestamp: 1740000040, Value: math.Copysign(0, -1)}},
	{Name: shadowTestName, Point: points.Point{Timestamp: 1740000030, Value: 7}},
	{Name: shadowTestName, Point: points.Point{Timestamp: 1740000020, Value: 8}},
}

func TestMirrorCrashLeavesDurablePrefix(t *testing.T) {
	if root := os.Getenv("CARBON_SHADOW_TEST_ROOT"); root != "" {
		step, err := strconv.Atoi(os.Getenv("CARBON_SHADOW_TEST_STEP"))
		require(t, err)
		m, err := OpenMirror(t.Context(), root)
		require(t, err)
		require(t, m.ClaimLive())
		require(t, m.Apply(shadowTestPoints[:1]))
		m.intake.observe = func(at intakeStep) {
			if at == intakeStep(step) {
				fmt.Fprintln(os.Stdout, "fault reached")
				select {}
			}
		}
		require(t, m.Apply(shadowTestPoints[1:2]))
		t.Fatal("mirror proceeded beyond fault")
	}

	for _, step := range []intakeStep{requestDurable, ownerCommitted, checkpointDurable, requestRetired} {
		t.Run(strconv.Itoa(int(step)), func(t *testing.T) {
			root, _ := createArchive(t)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMirrorCrashLeavesDurablePrefix$")
			cmd.Env = append(os.Environ(), "CARBON_SHADOW_TEST_ROOT="+root, fmt.Sprintf("CARBON_SHADOW_TEST_STEP=%d", step))
			cmd.Stderr = os.Stderr
			stdout, err := cmd.StdoutPipe()
			require(t, err)
			require(t, cmd.Start())
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			line, err := bufio.NewReader(stdout).ReadString('\n')
			if err != nil || line != "fault reached\n" {
				t.Fatalf("child did not reach crash point: %q, %v", line, err)
			}
			require(t, cmd.Process.Kill())
			if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not die from SIGKILL: %v", err)
			}

			m, err := OpenMirror(t.Context(), root)
			require(t, err)
			t.Cleanup(func() { require(t, m.Close()) })
			var prefix MirrorCheckpoint
			for _, p := range shadowTestPoints[:2] {
				prefix.Add(p)
			}
			if got := m.Checkpoint(); got != prefix {
				t.Fatalf("recovered %+v, want %+v", got, prefix)
			}
			if err := m.ClaimLive(); err == nil {
				t.Fatal("unclean session resumed without catch-up")
			}
			require(t, m.Close())
			owner, reader, err := OpenServing(t.Context(), root)
			require(t, err)
			defer func() { require(t, errors.Join(reader.Close(), owner.Close())) }()
			series, err := reader.Fetch(t.Context(), shadowTestName, 1740000010, 1740000050, 1740000060)
			require(t, err)
			var got []uint64
			for _, v := range series.Values {
				if !math.IsNaN(v) {
					got = append(got, math.Float64bits(v))
				}
			}
			want := []uint64{math.Float64bits(7), 1 << 63, math.Float64bits(1)}
			if !slices.Equal(got, want) {
				t.Fatalf("native values %x, want prefix plus baseline %x", got, want)
			}
		})
	}
}

func TestMirrorRejectsWholeUnsupportedBatch(t *testing.T) {
	root, _ := createArchive(t)
	m, err := OpenMirror(t.Context(), root)
	require(t, err)
	defer func() { require(t, m.Close()) }()
	require(t, m.ClaimLive())
	bad := shadowTestPoints[1]
	bad.Name = "fixture.unknown"
	err = m.Apply([]v2recv.Point{shadowTestPoints[0], bad})
	if !errors.Is(err, v2recv.ErrRequest) || m.Checkpoint() != (MirrorCheckpoint{}) {
		t.Fatalf("unknown catalog entry crossed the durable prefix: %v %v", err, m.Checkpoint())
	}
	if err := m.Apply(shadowTestPoints[:1]); !errors.Is(err, v2recv.ErrRequest) {
		t.Fatalf("failed session continued: %v", err)
	}
}
