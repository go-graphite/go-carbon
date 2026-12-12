// Package v2convert materializes occupied archive slots from an offline native
// checkpoint into verified portable singleton parts.
package v2convert

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

type Receipt struct {
	Version          int
	CheckpointSHA256 string
	CheckpointBytes  uint64
	Group            v2part.Group
	Part             v2part.PartID
	Source           v2part.Provenance
	Now              int64
	RollupPolicy     string `json:",omitempty"`
	Names            []string
	Dictionary       []DictionaryEntry `json:",omitempty"`
	Records          uint64
	Files            []File
}

// Convert checks the plan against an offline checkpoint, then writes and reads
// back every row before publishing. The destination must be absent or empty.
// maxBytes caps materialized row storage, in addition to the snapshot reader's
// cache and per-metric working storage.
func Convert(ctx context.Context, checkpoint, destination string, plan Plan, maxBytes int64) (Receipt, error) {
	return ConvertWithDictionary(ctx, checkpoint, destination, "", plan, maxBytes)
}

// ConvertWithDictionary also records the selected names' stable local IDs in
// the receipt. An empty dictionary path selects the original name-only export.
func ConvertWithDictionary(ctx context.Context, checkpoint, destination, dictionary string, plan Plan, maxBytes int64) (Receipt, error) {
	if maxBytes <= 0 {
		return Receipt{}, errors.New("positive materialized row byte limit required")
	}
	if err := plan.validate(); err != nil {
		return Receipt{}, err
	}
	checkpoint, destination, err := conversionPaths(checkpoint, destination)
	if err != nil {
		return Receipt{}, err
	}
	if dictionary != "" {
		dictionary, err = dictionaryPath(dictionary, checkpoint, destination)
		if err != nil {
			return Receipt{}, err
		}
	}
	m := materializer{plan: plan, remaining: maxBytes, parts: make(map[v2part.Scope]*partRows)}
	if err := m.readCheckpoint(ctx, checkpoint); err != nil {
		return Receipt{}, err
	}
	var ids []DictionaryEntry
	if dictionary != "" {
		ids, err = m.assignDictionary(ctx, dictionary)
		if err != nil {
			return Receipt{}, err
		}
	}
	return m.publish(ctx, destination, ids)
}

func conversionPaths(source, dest string) (string, string, error) {
	if source == "" || dest == "" {
		return "", "", errors.New("checkpoint and destination paths required")
	}
	source, err := filepath.Abs(source)
	if err != nil {
		return "", "", err
	}
	source, err = filepath.EvalSymlinks(source)
	if err != nil {
		return "", "", err
	}
	dest, err = filepath.Abs(dest)
	if err != nil {
		return "", "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(dest))
	if err != nil {
		return "", "", err
	}
	dest = filepath.Join(parent, filepath.Base(dest))
	if within(source, dest) || within(dest, source) {
		return "", "", errors.New("checkpoint and destination must be disjoint")
	}
	info, err := os.Lstat(dest)
	if errors.Is(err, os.ErrNotExist) {
		return source, dest, nil
	}
	if err != nil {
		return "", "", err
	}
	if !info.IsDir() {
		return "", "", errors.New("destination must be a directory")
	}
	dir, err := os.Open(dest)
	if err != nil {
		return "", "", err
	}
	names, readErr := dir.Readdirnames(1)
	if err := dir.Close(); err != nil {
		return "", "", err
	}
	if len(names) != 0 {
		return "", "", errors.New("destination is not empty")
	}
	if !errors.Is(readErr, io.EOF) {
		return "", "", readErr
	}
	return source, dest, nil
}

func within(dir, path string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (m *materializer) readCheckpoint(ctx context.Context, dir string) (err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	infos, err := checkpointInventory(ctx, root, m.plan.Files, nil)
	if err != nil {
		return err
	}
	if err := verifyFiles(ctx, root, m.plan.Files); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := openSource(dir, m.plan.Now)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	for _, name := range m.plan.Names {
		if err := ctx.Err(); err != nil {
			return err
		}
		snapshot, err := source.Snapshot(ctx, name)
		if err != nil {
			return fmt.Errorf("snapshot %q: %w", name, err)
		}
		if snapshot.Metadata.Name != name {
			return fmt.Errorf("snapshot identity differs for %q", name)
		}
		if err := m.addSnapshot(snapshot); err != nil {
			return fmt.Errorf("snapshot %q: %w", name, err)
		}
	}
	_, err = checkpointInventory(ctx, root, m.plan.Files, infos)
	return err
}

func (m *materializer) publish(ctx context.Context, destination string, ids []DictionaryEntry) (receipt Receipt, err error) {
	digest, err := checkpointDigest(m.plan.Files)
	if err != nil {
		return receipt, err
	}
	provenance := v2part.Provenance{Incarnation: m.plan.Incarnation, Stream: m.plan.Stream, MinOrder: m.plan.Order, MaxOrder: m.plan.Order}
	receipt = Receipt{Version: 1, Group: m.plan.Group, Part: m.plan.Part, Source: provenance, Now: m.plan.Now, RollupPolicy: m.plan.RollupPolicy, Names: m.plan.Names, Dictionary: ids}
	receipt.CheckpointSHA256 = hex.EncodeToString(digest[:])
	for _, f := range m.plan.Files {
		receipt.CheckpointBytes += f.Bytes
	}
	parent := filepath.Dir(destination)
	stage, err := os.MkdirTemp(parent, ".v2convert-")
	if err != nil {
		return receipt, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	root, err := os.OpenRoot(stage)
	if err != nil {
		return receipt, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	scopes := make([]v2part.Scope, 0, len(m.parts))
	for scope := range m.parts {
		scopes = append(scopes, scope)
	}
	slices.SortFunc(scopes, func(a, b v2part.Scope) int {
		if a.VShard != b.VShard {
			return cmp.Compare(a.VShard, b.VShard)
		}
		return cmp.Compare(a.Partition, b.Partition)
	})
	for i, scope := range scopes {
		part := m.parts[scope]
		slices.SortFunc(part.rows, func(a, b v2part.Row) int { return bytes.Compare(a.Key, b.Key) })
		name := fmt.Sprintf("part-%06d.sst", i)
		d, err := v2part.Write(ctx, root, name, v2part.Descriptor{
			Version: v2part.SchemaVersion, KeyVersion: v2part.KeyVersion,
			Scope: scope, Source: provenance, Encoding: singletonEncoding, Coverage: part.coverage,
		}, part.rows)
		if err != nil {
			return receipt, err
		}
		sidecar := name + ".descriptor"
		data, err := d.MarshalBinary()
		if err != nil {
			return receipt, err
		}
		if err := writeSynced(root, sidecar, data); err != nil {
			return receipt, err
		}
		index := 0
		if _, err := v2part.Scan(ctx, root, name, d, func(row v2part.Row) error {
			if index >= len(part.rows) || !bytes.Equal(row.Key, part.rows[index].Key) || !bytes.Equal(row.Value, part.rows[index].Value) {
				return errors.New("portable row differs on readback")
			}
			index++
			return nil
		}); err != nil {
			return receipt, err
		}
		if index != len(part.rows) {
			return receipt, errors.New("portable part is missing rows")
		}
		size, sidecarDigest, err := v2part.FingerprintFile(ctx, root, sidecar)
		if err != nil {
			return receipt, err
		}
		receipt.Records += d.Coverage.Records
		receipt.Files = append(receipt.Files,
			File{Name: name, Bytes: d.Bytes, SHA256: hex.EncodeToString(d.SHA256[:])},
			File{Name: sidecar, Bytes: size, SHA256: hex.EncodeToString(sidecarDigest[:])},
		)
		delete(m.parts, scope)
	}
	data, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return receipt, err
	}
	if err := writeSynced(root, "receipt.json", append(data, '\n')); err != nil {
		return receipt, err
	}
	if err := syncDirectory(stage); err != nil {
		return receipt, err
	}
	if err := ctx.Err(); err != nil {
		return receipt, err
	}
	// Use the filesystem's directory rename. os.Rename preemptively refuses
	// existing directories on Unix. The kernel can replace an empty directory
	// atomically and refuses one populated by another writer.
	if err := syscall.Rename(stage, destination); err != nil {
		return receipt, &os.LinkError{Op: "rename", Old: stage, New: destination, Err: err}
	}
	return receipt, syncDirectory(parent)
}

func writeSynced(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
