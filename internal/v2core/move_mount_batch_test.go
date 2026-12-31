package v2core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestCoverageMountBatchProcessResume(t *testing.T) {
	cfg := adoptConfig()
	cfg.DeferMerges = true
	const crashExit = 97
	if cut := os.Getenv("V2_MOUNT_BATCH_CUT"); cut != "" {
		root := os.Getenv("V2_MOUNT_BATCH_ROOT")
		b, err := os.ReadFile(os.Getenv("V2_MOUNT_BATCH_PARTS"))
		if err != nil {
			t.Fatal(err)
		}
		var parts []MovePart
		if err := json.Unmarshal(b, &parts); err != nil {
			t.Fatal(err)
		}
		batches := 0
		target, err := Open(root, cfg, Hooks{Stage: func(stage string) {
			if stage == "move-mount-batch" {
				batches++
			}
			if batches == 1 && stage == cut {
				os.Exit(crashExit)
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		defer target.Close()
		_, err = target.MountVerifiedMove(t.Context(), "transfer", parts)
		t.Fatalf("mount did not reach %s: %v", cut, err)
	}

	parts := coverageMountBatchFixture(t, cfg, mountIngestBatch+2)
	manifest := filepath.Join(t.TempDir(), "parts.json")
	b, err := json.Marshal(parts)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifest, b, 0600); err != nil {
		t.Fatal(err)
	}
	for _, cut := range []string{"move-mount-batch", "move-mount-mid-batch"} {
		t.Run(cut, func(t *testing.T) {
			root := t.TempDir()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCoverageMountBatchProcessResume$", "-test.timeout=30s")
			cmd.Env = append(os.Environ(), "V2_MOUNT_BATCH_CUT="+cut, "V2_MOUNT_BATCH_ROOT="+root, "V2_MOUNT_BATCH_PARTS="+manifest)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
				t.Fatalf("expected receiver crash, got %v\n%s", err, out)
			}
			commits := 0
			target, err := Open(root, cfg, Hooks{Stage: func(stage string) {
				if stage == "move-mount-batch" {
					commits++
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			checkMountBatchBindings(t, target, parts, mountIngestBatch)
			stats, err := target.MountVerifiedMove(t.Context(), "transfer", parts)
			if err != nil || stats.PartsPublished != uint64(len(parts)) || commits != 1 {
				t.Fatalf("resumed adoption: %+v, %v, new batch commits=%d", stats, err, commits)
			}
			checkMountBatchBindings(t, target, parts, 0)
			stats, err = target.MountVerifiedMove(t.Context(), "transfer", parts)
			if err != nil || stats.PartsPublished != uint64(len(parts)) || stats.BytesWritten != 0 || commits != 1 {
				t.Fatalf("completed adoption replay: %+v, %v, new batch commits=%d", stats, err, commits)
			}
		})
	}
}

func coverageMountBatchFixture(t *testing.T, cfg Config, count int) []MovePart {
	t.Helper()
	base := coverageMountFixture(t, cfg)
	type row struct {
		key   v2part.Key
		value []byte
	}
	var rows []row
	if err := v2part.ReadExpanded(t.Context(), base.Path, &base.Descriptor, func(k v2part.Key, value []byte) error {
		rows = append(rows, row{k, append([]byte(nil), value...)})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	parts := make([]MovePart, 0, count)
	for i := range count {
		file := make([]KV, 0, len(rows))
		for _, r := range rows {
			binary.BigEndian.PutUint64(r.key.Part[:8], uint64(i+1))
			key, err := v2part.Encode(r.key)
			if err != nil {
				t.Fatal(err)
			}
			file = append(file, KV{Key: key, Value: r.value})
		}
		path := filepath.Join(dir, fmt.Sprintf("%d.sst", i))
		d, err := WriteDenseRollupPart(path, file, base.Descriptor.Source)
		if err != nil {
			t.Fatal(err)
		}
		part := MovePart{Path: path, Descriptor: d}
		if err := VerifyCoverageMovePart(t.Context(), part); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, part)
	}
	return parts
}

func checkMountBatchBindings(t *testing.T, target *Engine, parts []MovePart, staged int) {
	t.Helper()
	count := len(parts)
	if staged != 0 {
		count = staged
	}
	snapshot := target.DBs()[0].NewSnapshot()
	defer snapshot.Close()
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	i := 0
	for valid := it.First(); valid; valid = it.Next() {
		var binding partImport
		if err := json.Unmarshal(it.Value(), &binding); err != nil {
			t.Fatal(err)
		}
		if i >= count || binding.Mount != "transfer" || binding.Pending != (staged != 0) || binding.Descriptor.SHA256 != parts[i].Descriptor.SHA256 {
			t.Fatalf("unexpected binding %d, pending=%v", i, binding.Pending)
		}
		i++
	}
	if err := it.Error(); err != nil || i != count {
		t.Fatalf("found %d/%d bindings, %v", i, count, err)
	}
	rows, err := snapshot.NewIter(rollupScanBounds())
	if err != nil {
		t.Fatal(err)
	}
	cursor := newHeaderCursor(rows, nil)
	defer cursor.Close()
	for i, p := range parts {
		if err := v2part.Read(t.Context(), p.Path, &p.Descriptor, func(key v2part.Key, want []byte) error {
			k, err := v2part.Encode(key)
			if err != nil {
				return err
			}
			found := cursor.SeekGE(k) && bytes.Equal(cursor.Key(), k)
			if found != (i < count) || found && !bytes.Equal(cursor.Value(), want) {
				return errors.New("unexpected mounted row")
			}
			return cursor.Error()
		}); err != nil {
			t.Fatalf("part %d rows: %v", i, err)
		}
	}
}
