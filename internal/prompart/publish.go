package prompart

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/oklog/ulid/v2"
)

const stagingPrefix = ".prom-part-"

func publishPart(ctx context.Context, dest string, d partDescriptor, src sourceBlock) (report ImportReport, err error) {
	parent, name := filepath.Split(filepath.Clean(dest))
	if !validPartName(name) || strings.HasPrefix(name, stagingPrefix) {
		return report, errors.New("destination must name a new part directory")
	}
	if parent == "" {
		parent = "."
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return report, fmt.Errorf("open destination parent: %w", err)
	}
	defer root.Close()
	if err := checkNewPart(root, name); err != nil {
		return report, err
	}

	return stagePart(ctx, root, d, src, 0, importIndexes{}, func(int) string { return name })
}

// stagePart verifies the exact source prefix consumed by the writer before
// publishing it. The batch caller uses the prefix length in the final name.
func stagePart(ctx context.Context, root *os.Root, d partDescriptor, src sourceBlock, limit uint64, indexes importIndexes, nameFor func(int) string) (report ImportReport, err error) {
	staging := stagingPrefix + rand.Text()
	if err := root.Mkdir(staging, 0700); err != nil {
		return report, fmt.Errorf("create part staging directory: %w", err)
	}
	defer func() {
		if cleanupErr := root.RemoveAll(staging); cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("remove part staging directory: %w", cleanupErr))
		}
	}()
	stage, err := root.OpenRoot(staging)
	if err != nil {
		return report, err
	}
	defer stage.Close()
	if err := src.openPartChunks(); err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, src.closePartChunks()) }()

	d, digest, size, n, err := buildPart(ctx, stage, d, src, limit)
	if err != nil {
		return report, fmt.Errorf("build part: %w", err)
	}
	if src.refs != nil {
		src.refs = src.refs[:n]
	}
	report, err = verifySealedPart(ctx, stage, digest, src, d, size)
	if err = errors.Join(err, src.closePartChunks()); err != nil {
		return report, err
	}
	if src.indexFile != nil {
		// Readback is complete. Other workers can fault immutable index
		// pages back in while this worker prepares its output image.
		dropSourceIndexPages(src.indexFile.Bytes())
	}
	if err := indexes.prepare(ctx, stage, digest); err != nil {
		return report, err
	}
	if err := syncDirectory(stage); err != nil {
		return report, fmt.Errorf("sync sealed part: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	name := nameFor(n)
	if err := renamePart(root, staging, name); err != nil {
		return report, fmt.Errorf("publish part: %w", err)
	}
	if err := syncDirectory(root); err != nil {
		return report, fmt.Errorf("verified part installed at %q, but destination sync failed: %w", name, err)
	}
	return report, nil
}

func verifySealedPart(ctx context.Context, root *os.Root, digest v2part.Digest, src sourceBlock, want partDescriptor, size uint64) (ImportReport, error) {
	p, err := openPart(root, digest)
	if err != nil {
		return ImportReport{}, fmt.Errorf("open sealed part: %w", err)
	}
	if p.desc.Version != want.Version || p.desc.Tenant != want.Tenant ||
		p.desc.Source != want.Source || p.desc.SourceBounds != want.SourceBounds {
		return ImportReport{}, errors.Join(errors.New("sealed part source identity differs from import"), p.close())
	}
	counts, err := verifyPart(ctx, p, src)
	if err = errors.Join(err, p.close()); err != nil {
		return ImportReport{}, fmt.Errorf("verify sealed part: %w", err)
	}
	d := p.desc
	return ImportReport{
		Tenant: d.Tenant, Block: ulid.ULID(d.Source.Incarnation), Part: hex.EncodeToString(d.Part[:]),
		Descriptor: hex.EncodeToString(digest[:]),
		MinTime:    d.MinMS, MaxTime: d.MaxMS, Series: d.Series, Samples: d.Samples, Stale: d.Stale,
		VerifiedSeries: counts.series, VerifiedSamples: counts.samples, VerifiedStale: counts.stale, PartBytes: size,
		SourceChunks: d.SourceChunks, VerifiedSourceChunks: counts.sourceChunks,
	}, nil
}

func checkNewPart(root *os.Root, name string) error {
	if _, err := root.Lstat(name); err == nil {
		return fmt.Errorf("destination %q: %w", name, fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func syncDirectory(root *os.Root) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(filesync.File(f), f.Close())
}

var errPartFull = errors.New("part reached byte limit")

func buildPart(ctx context.Context, stage *os.Root, d partDescriptor, src sourceBlock, limit uint64) (partDescriptor, v2part.Digest, uint64, int, error) {
	return buildSourcePart(stage, d, limit, func(b *partBuilder, storedSize func() uint64) (n int, err error) {
		decoder := sampleDecoder{source: src}
		reserve := descriptorReserve(d)
		err = src.scan(ctx, d.Tenant, d.blockBounds(), func(s sourceSeries) error {
			if len(s.chunks) != 0 {
				points, err := decoder.read(ctx, s)
				if err != nil {
					return err
				}
				if err := b.prepareSourceRow(s.labels, decoder.prepared); err != nil {
					return err
				}
				if limit != 0 && b.desc.SourceRows != 0 &&
					reserve+storedSize() > limit {
					return errPartFull
				}
				if err := b.writeSourceRow(decoder.prepared, points); err != nil {
					return err
				}
			}
			n++
			return nil
		})
		return n, err
	})
}

func buildSourcePart(stage *os.Root, d partDescriptor, limit uint64, scan func(*partBuilder, func() uint64) (int, error)) (_ partDescriptor, _ v2part.Digest, _ uint64, n int, err error) {
	data, err := createPartObject(stage, dataName, compressedMagic)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	defer func() { err = errors.Join(err, data.f.Close()) }()
	index, err := createPartObject(stage, indexName, compressedMagic)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	defer func() { err = errors.Join(err, index.f.Close()) }()

	dataFrames, err := newPartFrameWriter(data)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	defer dataFrames.enc.Close()
	indexWriter := newPartFrameWriter
	if d.Source.Stream == floatIntakeStream {
		indexWriter = newIntakeIndexFrameWriter
	}
	indexFrames, err := indexWriter(index)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	defer indexFrames.enc.Close()
	if _, err := io.WriteString(dataFrames, d.dataMagic()); err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	if _, err := io.WriteString(indexFrames, floatIndexMagic); err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	d.DataRawBytes = uint64(len(d.dataMagic()))
	b := partBuilder{data: dataFrames, index: indexFrames, desc: d}
	n, err = scan(&b, func() uint64 {
		return data.n + index.n + dataFrames.upperSize(len(b.dataRow)) + indexFrames.upperSize(len(b.row))
	})
	if err != nil && !errors.Is(err, errPartFull) {
		return d, v2part.Digest{}, 0, n, err
	}
	if err := errors.Join(dataFrames.flush(), indexFrames.flush()); err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	b.desc.Files[0], err = data.seal(dataName)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	b.desc.Files[1], err = index.seal(indexName)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	db, err := b.desc.seal()
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	size := uint64(len(db)) + data.n + index.n
	if limit != 0 && size > limit {
		return d, v2part.Digest{}, 0, n, fmt.Errorf("source series does not fit in %d sealed bytes (needs %d)", limit, size)
	}
	f, err := stage.OpenFile(descriptorName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return d, v2part.Digest{}, 0, n, err
	}
	if _, err = f.Write(db); err == nil {
		err = filesync.File(f)
	}
	err = errors.Join(err, f.Close())
	return b.desc, sha256.Sum256(db), size, n, err
}

// The tenant and fixed fields are already known. Reserve the longest possible
// JSON encoding for the mutable numeric fields and digest arrays.
func descriptorReserve(d partDescriptor) uint64 {
	const largest = ^uint64(0)
	d.SourceRows, d.SourceChunks, d.DataRawBytes = largest, largest, largest
	d.Series, d.Samples, d.Stale = largest, largest, largest
	d.MinMS, d.MaxMS = -1<<63, -1<<63
	for i := range d.Part {
		d.Part[i] = 255
	}
	d.Files[0].Name, d.Files[1].Name = dataName, indexName
	for i := range d.Files {
		d.Files[i].Bytes = largest
		for j := range d.Files[i].SHA256 {
			d.Files[i].SHA256[j] = 255
		}
	}
	encoded, _ := json.MarshalIndent(d, "", "  ")
	return uint64(len(encoded)) + 1
}
