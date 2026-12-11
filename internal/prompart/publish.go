package prompart

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/v2part"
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

	staging := stagingPrefix + rand.Text()
	if err := root.Mkdir(staging, 0700); err != nil {
		return report, fmt.Errorf("create part staging directory: %w", err)
	}
	published := false
	defer func() {
		if !published {
			if cleanupErr := root.RemoveAll(staging); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("remove part staging directory: %w", cleanupErr))
			}
		}
	}()
	stage, err := root.OpenRoot(staging)
	if err != nil {
		return report, err
	}
	defer stage.Close()

	d, digest, size, err := buildPart(ctx, stage, d, src)
	if err != nil {
		return report, fmt.Errorf("build part: %w", err)
	}
	p, err := openPart(stage, digest)
	if err != nil {
		return report, fmt.Errorf("open sealed part: %w", err)
	}
	counts, err := verifyPart(ctx, p, src)
	if err = errors.Join(err, p.close()); err != nil {
		return report, fmt.Errorf("verify sealed part: %w", err)
	}
	if err := syncDirectory(stage); err != nil {
		return report, fmt.Errorf("sync sealed part: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	if err := renamePart(root, staging, name); err != nil {
		return report, fmt.Errorf("publish part: %w", err)
	}
	published = true
	if err := syncDirectory(root); err != nil {
		return report, fmt.Errorf("verified part installed at %q, but destination sync failed: %w", dest, err)
	}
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

func buildPart(ctx context.Context, stage *os.Root, d partDescriptor, src sourceBlock) (_ partDescriptor, _ v2part.Digest, _ uint64, err error) {
	data, err := createPartObject(stage, dataName, compressedMagic)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	defer func() { err = errors.Join(err, data.f.Close()) }()
	index, err := createPartObject(stage, indexName, compressedMagic)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	defer func() { err = errors.Join(err, index.f.Close()) }()

	dataFrames, err := newPartFrameWriter(data)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	defer dataFrames.enc.Close()
	indexFrames, err := newPartFrameWriter(index)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	defer indexFrames.enc.Close()
	if _, err := io.WriteString(dataFrames, d.dataMagic()); err != nil {
		return d, v2part.Digest{}, 0, err
	}
	if _, err := io.WriteString(indexFrames, floatIndexMagic); err != nil {
		return d, v2part.Digest{}, 0, err
	}
	d.DataRawBytes = uint64(len(d.dataMagic()))
	b := partBuilder{data: dataFrames, index: indexFrames, desc: d}
	decoder := sampleDecoder{source: src}
	err = src.scan(ctx, d.Tenant, d.blockBounds(), func(s sourceSeries) error {
		points, err := decoder.read(ctx, s)
		if err != nil {
			return err
		}
		return b.addSourceRow(s.labels, decoder.prepared, points)
	})
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	if err := errors.Join(dataFrames.flush(), indexFrames.flush()); err != nil {
		return d, v2part.Digest{}, 0, err
	}
	b.desc.Files[0], err = data.seal(dataName)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	b.desc.Files[1], err = index.seal(indexName)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	db, err := b.desc.seal()
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	f, err := stage.OpenFile(descriptorName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return d, v2part.Digest{}, 0, err
	}
	if _, err = f.Write(db); err == nil {
		err = filesync.File(f)
	}
	err = errors.Join(err, f.Close())
	return b.desc, sha256.Sum256(db), uint64(len(db)) + data.n + index.n, err
}
