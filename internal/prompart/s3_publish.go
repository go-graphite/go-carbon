package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/filesync"
)

// ExportS3Publication creates a new upload tree from one completed import.
// It leaves the source untouched and returns the new manifest pin. Upload
// the manifest last after all files it references are durable.
func ExportS3Publication(ctx context.Context, inventory, dest, shard string) (string, error) {
	if shard == "" || len(shard) > 160 {
		return "", errors.New("invalid S3 publication name")
	}
	source, err := os.OpenRoot(inventory)
	if err != nil {
		return "", err
	}
	defer source.Close()
	m, err := readInventory(source)
	if err != nil {
		return "", err
	}
	if err := validateInventoryFiles(source, m); err != nil {
		return "", err
	}
	parentPath, name := filepath.Split(filepath.Clean(dest))
	if !validPartName(name) || strings.HasPrefix(name, stagingPrefix) {
		return "", errors.New("destination must name a new publication directory")
	}
	if parentPath == "" {
		parentPath = "."
	}
	parent, err := os.OpenRoot(parentPath)
	if err != nil {
		return "", err
	}
	defer parent.Close()
	if err := checkNewPart(parent, name); err != nil {
		return "", err
	}
	stage := stagingPrefix + rand.Text()
	if err := parent.Mkdir(stage, 0700); err != nil {
		return "", err
	}
	defer parent.RemoveAll(stage)
	root, err := parent.OpenRoot(stage)
	if err != nil {
		return "", err
	}
	defer root.Close()
	prefix := filepath.Join("prom-pub-v1", hex.EncodeToString([]byte(shard)))
	for _, kind := range []string{"descriptor", "index", "data", "frames", "manifest"} {
		if err := root.MkdirAll(filepath.Join(prefix, kind), 0700); err != nil {
			return "", err
		}
	}
	parts := make([]inventoryPart, len(m.Parts))
	err = openLocalParts(ctx, len(parts), func(ctx context.Context, i int) error {
		entry, err := exportS3Part(ctx, source, root, shard, m, m.Parts[i])
		if err != nil {
			return fmt.Errorf("export %s: %w", m.Parts[i].name(), err)
		}
		parts[i] = entry
		return nil
	})
	if err != nil {
		return "", err
	}
	m.Parts = parts
	raw, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	if len(raw) > maxInventoryBytes {
		return "", errors.New("publication manifest exceeds size limit")
	}
	pin := sha256.Sum256(raw)
	if err := writeInventoryFile(root, s3ObjectKey(shard, "manifest", pin), raw); err != nil {
		return "", err
	}
	for _, dir := range []string{"descriptor", "index", "data", "frames", "manifest", ".", ".."} {
		path := filepath.Join(prefix, dir)
		sub, err := root.OpenRoot(path)
		if err != nil {
			return "", err
		}
		if err := errors.Join(syncDirectory(sub), sub.Close()); err != nil {
			return "", err
		}
	}
	if err := syncDirectory(root); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := renamePart(parent, stage, name); err != nil {
		return "", err
	}
	return hex.EncodeToString(pin[:]), syncDirectory(parent)
}

func exportS3Part(ctx context.Context, source, root *os.Root, shard string, m importedInventory, entry inventoryPart) (inventoryPart, error) {
	part, err := source.OpenRoot(entry.name())
	if err != nil {
		return entry, err
	}
	defer part.Close()
	raw, err := readInventoryFile(part, descriptorName, maxDescriptorBytes)
	if err != nil {
		return entry, err
	}
	pin, err := entry.digest()
	if err != nil {
		return entry, err
	}
	d, err := readPartDescriptor(bytes.NewReader(raw), pin)
	if err != nil {
		return entry, err
	}
	if d.FrameTable != nil {
		return entry, errors.New("expected a canonical importer descriptor")
	}
	if err := validateInventoryDescriptor(m, entry, d, uint64(len(raw))+d.Files[0].Bytes+d.Files[1].Bytes); err != nil {
		return entry, err
	}

	var index builtSparseDirectory
	err = exportCanonicalObject(part, root, shard, "index", d.Files[1], func(r io.Reader) error {
		ref := d.Files[1]
		var err error
		index, err = deriveSparseDirectory(ctx, ref.SHA256, d, true, func(observe func([]byte, []byte, uint32) error) (*partInput, error) {
			return newPartInput(r, ref, floatIndexMagic, true, observe)
		})
		return err
	})
	if err != nil {
		return entry, err
	}

	table := []byte(s3FrameTableMagic)
	err = exportCanonicalObject(part, root, shard, "data", d.Files[0], func(r io.Reader) error {
		_, err := scanDataFrames(ctx, r, d, func(frame []byte) error {
			if len(table) == len(s3FrameTableMagic) {
				if err := checkS3DataHeader(frame, d.dataMagic()); err != nil {
					return err
				}
			}
			if len(table)+len(index.data) > maxS3FrameTableBytes-sparseFrameBytes {
				return errS3FrameTable
			}
			table = appendS3Frame(table, frame)
			return nil
		})
		return err
	})
	if err != nil {
		return entry, err
	}
	if d.SourceRows != 0 {
		table = appendS3Boundary(table, index.first)
		table = appendS3Boundary(table, index.last)
	}
	table = append(table, index.data...)
	if len(table) > maxS3FrameTableBytes {
		return entry, errS3FrameTable
	}
	ref := blob{Name: s3FrameTableName, Bytes: uint64(len(table)), SHA256: sha256.Sum256(table)}
	if err := writeInventoryFile(root, s3ObjectKey(shard, "frames", ref.SHA256), table); err != nil {
		return entry, err
	}
	d.FrameTable = &ref
	raw, err = d.seal()
	if err != nil {
		return entry, err
	}
	pin = sha256.Sum256(raw)
	entry.Descriptor = hex.EncodeToString(pin[:])
	return entry, writeInventoryFile(root, s3ObjectKey(shard, "descriptor", pin), raw)
}

// Consume and verify the same byte stream that lands in the upload tree.
func exportCanonicalObject(part, root *os.Root, shard, kind string, ref blob, verify func(io.Reader) error) error {
	in, err := part.Open(ref.Name)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != ref.Bytes {
		return fmt.Errorf("invalid canonical %s length or type", kind)
	}
	out, err := root.OpenFile(inventoryTemp+rand.Text(), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = verify(io.TeeReader(in, out))
	if err == nil {
		err = filesync.File(out)
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	return root.Rename(filepath.Base(out.Name()), s3ObjectKey(shard, kind, ref.SHA256))
}
