package v2daemon

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2wire"
)

var fixtureKey = bytes.Repeat([]byte{0x5a}, v2wire.MinKeyBytes)

func openFrame(t *testing.T, address string, f v2wire.Frame) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", address, 3*time.Second)
	require(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require(t, c.SetDeadline(time.Now().Add(3*time.Second)))
	require(t, v2wire.Write(c, f, fixtureKey))
	return c
}

func TestIntakeCrashRecovery(t *testing.T) {
	if root := os.Getenv("V2_INTAKE_TEST_ROOT"); root != "" {
		step, err := strconv.Atoi(os.Getenv("V2_INTAKE_TEST_STEP"))
		require(t, err)
		store, err := Open(t.Context(), root)
		require(t, err)
		server, err := store.listen(t.Context(), "127.0.0.1:0", fixtureKey, func(at intakeStep) {
			if at == intakeStep(step) {
				fmt.Fprintln(os.Stdout, "fault reached")
				select {}
			}
		})
		require(t, err)
		fmt.Fprintln(os.Stdout, server.Addr())
		<-server.Done()
		t.Fatal("listener stopped before the test killed it")
	}

	points := []byte("fixture.daemon -0 1740000040\nfixture.daemon 7 1740000030\n")
	frame := v2wire.Frame{Position: v2wire.Position{Stream: [16]byte{1}, Sequence: 1}, Kind: v2wire.Data, Body: points}
	for _, tc := range []struct {
		name string
		step intakeStep
	}{
		{"request-durable", requestDurable},
		{"owner-committed", ownerCommitted},
		{"checkpoint-durable", checkpointDurable},
		{"request-retired", requestRetired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, _ := createArchive(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestIntakeCrashRecovery$")
			cmd.Env = append(os.Environ(), "V2_INTAKE_TEST_ROOT="+root, fmt.Sprintf("V2_INTAKE_TEST_STEP=%d", tc.step))
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, err := cmd.StdoutPipe()
			require(t, err)
			require(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			ready := bufio.NewReader(stdout)
			address, err := ready.ReadString('\n')
			require(t, err)
			c := openFrame(t, strings.TrimSpace(address), frame)
			line, err := ready.ReadString('\n')
			if err != nil || line != "fault reached\n" {
				t.Fatalf("child did not reach %s: %q, %v", tc.name, line, err)
			}
			require(t, cmd.Process.Kill())
			if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not die from SIGKILL: %v, %s", err, stderr.String())
			}
			if _, err := v2wire.Read(c, fixtureKey); err == nil {
				t.Fatal("child acknowledged before the fault")
			}

			store, err := Open(t.Context(), root)
			require(t, err)
			t.Cleanup(func() { require(t, store.Close()) })
			server, err := store.Listen(t.Context(), "127.0.0.1:0", fixtureKey)
			require(t, err)
			resent := openFrame(t, server.Addr().String(), frame)
			ack, err := v2wire.Read(resent, fixtureKey)
			require(t, err)
			want := frame.Acknowledgement()
			if ack.Kind != want.Kind || ack.Position != want.Position || !bytes.Equal(ack.Body, want.Body) {
				t.Fatalf("retry acknowledgement = %+v, want %+v", ack, want)
			}
			if got := server.Stats(); got.Retries != 1 || got.Applied != 0 {
				t.Fatalf("retry applied additional points: %+v", got)
			}
			require(t, store.Close())
			if _, err := os.Stat(filepath.Join(root, "intake.request")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("request remains after recovery: %v", err)
			}
			assertIntakeArchive(t, root)
		})
	}
}

func assertIntakeArchive(t *testing.T, root string) {
	t.Helper()
	owner, err := v2core.OpenReadOnly(t.Context(), root)
	require(t, err)
	defer func() { require(t, owner.Close()) }()
	snap, err := owner.Snapshot()
	require(t, err)
	defer func() { require(t, snap.Close()) }()
	l0, err := snap.L0()
	require(t, err)
	if l0.Segments != 1 || l0.Rows != 2 {
		t.Fatalf("physical counts = %+v, want one segment and two rows", l0)
	}
	parts, err := snap.Parts()
	require(t, err)
	got := make(map[int64]uint64)
	for _, part := range parts {
		require(t, snap.Scan(t.Context(), part.Scope, func(row v2part.Row) error {
			k, err := v2part.Decode(row.Key)
			if err != nil || k.Archive != 0 {
				return err
			}
			sample, _, correction, err := sealrollup.ReadRecord(row.Value)
			if err == nil && correction {
				if _, exists := got[sample.Time]; exists {
					return fmt.Errorf("duplicate logical point at %d", sample.Time)
				}
				got[sample.Time] = sample.Bits
			}
			return err
		}))
	}
	if len(got) != 2 || got[1740000040] != 0x8000000000000000 || got[1740000030] != 0x401c000000000000 {
		t.Fatalf("logical corrections = %x, want -0 and 7", got)
	}
	t.Logf("reopened: physical rows=%d, logical corrections=%d", l0.Rows, len(got))
}

func TestIntakeListenerBindRefusal(t *testing.T) {
	root, _ := createArchive(t)
	store, err := Open(t.Context(), root)
	require(t, err)
	defer func() { require(t, store.Close()) }()
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require(t, err)
	defer occupied.Close()
	address := occupied.Addr().String()
	if _, err := store.Listen(t.Context(), address, nil); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("bind to occupied address = %v", err)
	}
	if store.receiver != nil || store.intakeRoot != nil {
		t.Fatal("failed bind installed receiver state")
	}
	if _, err := store.Listen(t.Context(), "127.0.0.1:0", nil); err != nil {
		t.Fatalf("opening a listener after failed bind: %v", err)
	}
	if _, err := store.Listen(t.Context(), "127.0.0.1:0", nil); err == nil {
		t.Fatal("second listener replaced the first")
	}
}
