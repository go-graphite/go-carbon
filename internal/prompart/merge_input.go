package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

// FloatArchiveInput is a generation opened for an archive merge. It holds
// descriptors only. The caller must keep the generation on disk until the
// merge returns.
type FloatArchiveInput struct {
	parts           []archiveInputPart
	source          v2part.Provenance
	expired         bool
	catalogManifest string
}

type archiveInputPart struct {
	desc     *partDescriptor
	archive  *archiveBlockRef
	resident *sealedPart
	dir      string
	late     map[int]prom.LateSamples
	lateRef  blob
}

func (p *archiveInputPart) hasLate() bool { return len(p.late) != 0 || p.lateRef.Name != "" }

// OpenFloatSealForMerge opens a committed writable generation for compaction.
func OpenFloatSealForMerge(ctx context.Context, dir string, id v2part.PartID, first, last uint64) (FloatArchiveInput, error) {
	return openFloatArchiveInput(ctx, dir, id, first, last, floatIntakeStream)
}

// OpenFloatArchiveForMerge opens a committed archive generation for compaction.
func OpenFloatArchiveForMerge(ctx context.Context, dir string, id v2part.PartID, first, last uint64) (FloatArchiveInput, error) {
	return openFloatArchiveInput(ctx, dir, id, first, last, floatArchiveStream)
}

func openFloatArchiveInput(ctx context.Context, dir string, id v2part.PartID, first, last uint64, stream string) (FloatArchiveInput, error) {
	if err := ctx.Err(); err != nil {
		return FloatArchiveInput{}, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return FloatArchiveInput{}, err
	}
	defer root.Close()
	m, digest, err := readFloatSealManifest(root, id, first, last, stream)
	if err != nil {
		return FloatArchiveInput{}, err
	}
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return FloatArchiveInput{}, err
	}
	expired, err := inspectFloatExpiry(root, entries, m, digest)
	if err != nil {
		return FloatArchiveInput{}, err
	}
	out := FloatArchiveInput{source: m.Source, expired: len(expired.names) != 0}
	if stream == floatArchiveStream {
		raw, err := compactCatalogManifest(m)
		if err != nil {
			return FloatArchiveInput{}, err
		}
		out.catalogManifest = fmt.Sprintf("%x", sha256.Sum256(raw))
	}
	seen := make(map[string]bool)
	for _, name := range m.Parts {
		if err := ctx.Err(); err != nil {
			return FloatArchiveInput{}, err
		}
		if _, dropped := expired.names[name]; dropped {
			continue
		}
		var digest v2part.Digest
		_, _ = hex.Decode(digest[:], []byte(name))
		part, err := root.OpenRoot(name)
		if err != nil {
			return FloatArchiveInput{}, err
		}
		desc, err := readFloatPartDescriptor(part, digest, m.Source)
		if err = errors.Join(err, part.Close()); err != nil {
			return FloatArchiveInput{}, err
		}
		if err := validateFloatSealLabelBounds(desc, m.LabelBounds); err != nil {
			return FloatArchiveInput{}, err
		}
		var archive *archiveBlockRef
		if ref, ok := m.ArchiveBlocks[name]; ok {
			block := floatSealReadBlock(sealedPart{desc: desc}, nil)
			if err := block.setArchiveBlock(ref); err != nil {
				return FloatArchiveInput{}, err
			}
			archive = &ref
		}
		if stream == floatIntakeStream && seen[desc.Tenant] {
			return FloatArchiveInput{}, errors.New("duplicate tenant in Prometheus seal")
		}
		seen[desc.Tenant] = true
		late, err := inlineFloatSealLate(m, desc)
		if err != nil {
			return FloatArchiveInput{}, err
		}
		out.parts = append(out.parts, archiveInputPart{
			desc: &desc, archive: archive, dir: filepath.Join(dir, name), late: late, lateRef: m.LateObjects[name],
		})
	}
	return out, nil
}

// archiveDiskRows walks canonical index and data files in lockstep. There
// is no derived row or frame directory. The digests must match at EOF,
// before a generation can be published.
type archiveDiskRows struct {
	partReader
	dataAt   uint64
	keys     [2]labels.Labels
	builders [2]labels.ScratchBuilder
	scratch  sourceRowKeyScratch
	late     *archiveLateRows
}

func openArchiveDiskRows(ctx context.Context, p *archiveInputPart) (_ *archiveDiskRows, err error) {
	root, err := os.OpenRoot(p.dir)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	d := p.desc
	magic := d.dataMagic()
	size := d.DataRawBytes
	remaining := size
	data, err := openPartInputWithFrames(root, d.Files[0], magic, true, func(_, _ []byte, raw uint32) error {
		if uint64(raw) != min(remaining, dataBlockSize) {
			return errors.New("unexpected sealed data frame size")
		}
		remaining -= uint64(raw)
		return nil
	})
	if err != nil {
		return nil, err
	}
	index, err := openPartInput(root, d.Files[1], floatIndexMagic, true)
	if err != nil {
		return nil, errors.Join(err, data.close())
	}
	rows := &archiveDiskRows{
		partReader: partReader{desc: *d, data: data, index: index, offset: uint64(len(magic)), rawBytes: size},
		dataAt:     uint64(len(magic)),
	}
	if p.lateRef.Name != "" {
		rows.late, err = openArchiveLateRows(ctx, root, d.SourceRows, p.lateRef)
		if err != nil {
			return nil, errors.Join(err, rows.close())
		}
	}
	return rows, nil
}

func (r *archiveDiskRows) next(ordinal int) (labels.Labels, run, error) {
	if err := r.scratch.readBuffered(r.index.Reader); err != nil {
		return labels.EmptyLabels(), run{}, err
	}
	slot := ordinal % len(r.keys)
	b := &r.builders[slot]
	b.Reset()
	b.SetUnsafeAdd(true)
	for _, p := range r.scratch.pairs {
		b.Add(r.scratch.string(p.start, p.nameEnd), r.scratch.string(p.value, p.end))
	}
	b.Overwrite(&r.keys[slot])
	b.Reset()
	if ordinal != 0 && labels.Compare(r.keys[1-slot], r.keys[slot]) >= 0 {
		return labels.EmptyLabels(), run{}, errors.New("unordered source row keys")
	}
	row, err := r.readRunIndex()
	if err == nil && (row.MinMS < r.desc.SourceBounds.MinTime || row.MaxMS >= r.desc.SourceBounds.MaxTime) {
		err = errors.New("source row outside block bounds")
	}
	return r.keys[slot], row, err
}

func (r *archiveDiskRows) skipData(ctx context.Context, offset uint64) error {
	for r.dataAt < offset {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := r.data.Discard(int(min(offset-r.dataAt, partIOBuffer)))
		r.dataAt += uint64(n)
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *archiveDiskRows) read(ctx context.Context, row run, dst *sourceRun) error {
	if err := r.skipData(ctx, row.Offset); err != nil {
		return err
	}
	// The usual run fits inside one read-ahead buffer. It remains valid
	// through sample decode. Larger runs use the shared crossing read.
	if row.Bytes <= uint64(r.data.Size()) {
		payload, err := r.data.Peek(int(row.Bytes))
		if err != nil {
			return err
		}
		err = r.decodeSourceRun(payload, row, dst)
		_, _ = r.data.Discard(int(row.Bytes))
		r.dataAt = row.Offset + row.Bytes
		return err
	}
	r.dataAt = row.Offset + row.Bytes
	return r.readSourceRun(row, dst)
}

func (r *archiveDiskRows) finish(ctx context.Context) error {
	if err := r.skipData(ctx, r.rawBytes); err != nil {
		return err
	}
	if r.late != nil && r.late.next != 0 {
		return errFloatLate
	}
	return r.partReader.finish()
}

func (r *archiveDiskRows) close() error {
	var err error
	if r.late != nil {
		err = r.late.close()
	}
	return errors.Join(err, r.partReader.close())
}
