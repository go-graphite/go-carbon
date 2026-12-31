package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

const floatIntakeStream = "prometheus-rw1"
const floatManifest = "seal.json"

type floatSealManifest struct {
	Source          v2part.Provenance
	Parts           []string
	LabelBounds     map[string]sourceBounds    `json:",omitempty"`
	ArchiveBlocks   map[string]archiveBlockRef `json:",omitempty"`
	VerifiedArchive *verifiedFloatArchive      `json:",omitempty"`
	// Late is the legacy inline metadata keyed by tenant.
	Late        map[string]map[int][]int64 `json:",omitempty"`
	Membership  map[string]blob            `json:",omitempty"`
	LateObjects map[string]blob            `json:",omitempty"`
}

// FloatSeal owns an open, verified generation until installed in its reader.
type FloatSeal struct {
	blocks         []sealedBlock
	labelBounds    map[string]sourceBounds
	manifestDigest v2part.Digest
	expired        ExpiredFloatParts
}

func (s FloatSeal) ManifestDigest() v2part.Digest { return s.manifestDigest }

func (s FloatSeal) ExpiredParts() ExpiredFloatParts { return s.expired }

func (s FloatSeal) Close() error {
	var err error
	for _, b := range s.blocks {
		err = errors.Join(err, b.close())
	}
	return err
}

// WithFloatSealLabelBounds records the nominal label-index start before the
// seal is committed. A previous in-order seal sets the truncation boundary,
// which can precede this seal's first sample.
func (r *Reader) WithFloatSealLabelBounds(head FloatHead) FloatHead {
	if len(head.blocks) == 0 {
		return head
	}
	head.labelBounds = make(map[string]sourceBounds, len(head.blocks))
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, block := range head.blocks {
		bounds := block.bounds()
		if previous, ok := r.floatSealEnds[block.tenant]; ok && previous <= bounds.MinTime {
			bounds.MinTime = previous
		}
		head.labelBounds[block.tenant] = bounds
	}
	return head
}

// PublishFloatSeal writes a generation into a private staging directory,
// opens and verifies every part, then publishes the directory atomically.
func PublishFloatSeal(ctx context.Context, dir string, id v2part.PartID, first, last uint64, head FloatHead, indexed bool) (_ FloatSeal, err error) {
	seal, _, err := publishFloatGeneration(ctx, dir, id, first, last, floatIntakeStream, func(root *os.Root, m *floatSealManifest, seal *FloatSeal) error {
		m.LabelBounds, seal.labelBounds = head.labelBounds, head.labelBounds
		if len(head.blocks) != 0 {
			m.Membership = make(map[string]blob, len(head.blocks))
		}
		for _, b := range head.blocks {
			if err := root.Mkdir("part", 0700); err != nil {
				return err
			}
			part, err := root.OpenRoot("part")
			if err != nil {
				return err
			}
			digest, rows, membership, err := b.writePart(ctx, part, m.Source, indexed)
			if err != nil {
				return errors.Join(err, part.Close())
			}
			name := hex.EncodeToString(digest[:])
			if len(b.part.late) != 0 {
				ref, err := writeFloatLate(ctx, part, b.part.late)
				if err != nil {
					return errors.Join(err, part.Close())
				}
				if m.LateObjects == nil {
					m.LateObjects = make(map[string]blob)
				}
				m.LateObjects[name] = ref
			}
			if err := syncDirectory(part); err != nil {
				return errors.Join(err, part.Close())
			}
			p, openErr := openFloatPart(ctx, part, digest, m.Source, indexed, &rows)
			if openErr == nil {
				if !p.mapFloatIndex() {
					// The live builder borrowed key text from the head.
					// Heap fallback must own its own compact copy.
					if q, _ := floatIndexParts(p.index); q != nil {
						var size int
						for _, text := range q.symbols {
							size += len(text)
						}
						q.ownSymbols(size, nil)
					}
				}
				p.late = b.part.late
				seal.blocks = append(seal.blocks, floatSealReadBlock(p, m.LabelBounds))
			}
			if err := errors.Join(openErr, part.Close()); err != nil {
				return err
			}
			m.Membership[name] = membership
			if err := root.Rename("part", name); err != nil {
				return err
			}
			m.Parts = append(m.Parts, name)
		}
		return nil
	}, nil)
	return seal, err
}

// The committed name is the recovery record. Callers must never remove
// inputs after an uncertain directory sync.
func publishFloatGeneration(ctx context.Context, dir string, id v2part.PartID, first, last uint64, stream string,
	write func(*os.Root, *floatSealManifest, *FloatSeal) error, onStage func(string),
) (_ FloatSeal, committed bool, err error) {
	if first == 0 || last < first {
		return FloatSeal{}, false, errors.New("invalid or empty Prometheus seal")
	}
	stage := dir + ".tmp"
	if err := os.Mkdir(stage, 0700); err != nil {
		return FloatSeal{}, false, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	root, err := os.OpenRoot(stage)
	if err != nil {
		return FloatSeal{}, false, err
	}
	defer root.Close()
	m := floatSealManifest{Source: v2part.Provenance{Incarnation: id, Stream: stream, MinOrder: first, MaxOrder: last, Seq: last}}
	var seal FloatSeal
	defer func() {
		if err != nil {
			err = errors.Join(err, seal.Close())
		}
	}()
	if err := write(root, &m, &seal); err != nil {
		return FloatSeal{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return FloatSeal{}, false, err
	}
	if err := seal.bindArchive(m); err != nil {
		return FloatSeal{}, false, err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return FloatSeal{}, false, err
	}
	raw = append(raw, '\n')
	if len(raw) > maxInventoryBytes {
		return FloatSeal{}, false, errors.New("Prometheus seal manifest exceeds size limit")
	}
	seal.manifestDigest = sha256.Sum256(raw)
	f, err := root.OpenFile(floatManifest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return FloatSeal{}, false, err
	}
	if _, err = f.Write(raw); err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return FloatSeal{}, false, err
	}
	if err := syncDirectory(root); err != nil {
		return FloatSeal{}, false, err
	}
	parent, err := os.OpenRoot(filepath.Dir(dir))
	if err != nil {
		return FloatSeal{}, false, err
	}
	defer parent.Close()
	if onStage != nil {
		onStage("before-rename")
	}
	if err := renamePart(parent, filepath.Base(stage), filepath.Base(dir)); err != nil {
		return FloatSeal{}, false, err
	}
	if onStage != nil {
		onStage("after-rename")
	}
	if err := syncDirectory(parent); err != nil {
		return FloatSeal{}, true, err
	}
	return seal, true, nil
}

func (b floatBlock) writePart(ctx context.Context, root *os.Root, source v2part.Provenance, indexed bool) (v2part.Digest, sealedPart, blob, error) {
	rows := sealedPart{
		runs:       make([]run, 0, len(b.part.keys)),
		membership: &ownerMembershipIndex{short: make([]byte, len(b.part.keys))},
	}
	var index *queryIndexBuilder
	if indexed {
		var builder queryIndexBuilder
		var err error
		if b.part.headLabelCount != 0 {
			builder, err = newCountedSealQueryIndexBuilder(ctx, len(b.part.keys), b.part.headLabelCount)
		} else {
			builder, err = newSealQueryIndexBuilder(ctx, b.part.keys)
		}
		if err != nil {
			return v2part.Digest{}, sealedPart{}, blob{}, err
		}
		index = &builder
	} else {
		rows.keys = b.part.keys
	}
	d := partDescriptor{
		Version: compactSourceVersion, TimeUnit: "ms", Tenant: b.tenant, Group: intakeGroup,
		Source: source, SourceBounds: b.bounds(),
	}
	_, digest, _, _, err := buildSourcePart(root, d, 0, func(builder *partBuilder, _ func() uint64) (int, error) {
		var samples []sample
		var packed []byte
		var decoder sampleDecoder
		for i, key := range b.part.keys {
			if err := ctx.Err(); err != nil {
				return i, err
			}
			builder.row = index.appendSealRowKey(builder.row[:0], key)
			if b.part.liveTyped != nil && len(b.part.liveTyped[i].chunks) != 0 {
				src := b.part.liveTyped[i]
				samples, err := decoder.decode(ctx, src)
				if err != nil {
					return i, err
				}
				if err := builder.prepareSourceRun(src); err != nil {
					return i, err
				}
				r := b.part.runs[i]
				if err := rows.membership.add(ctx, i, r, samples, false, b.part.late[i]); err != nil {
					return i, err
				}
				r.Offset, r.Bytes = builder.desc.DataRawBytes, uint64(len(builder.dataRow))
				rows.runs = append(rows.runs, r)
				if err := builder.writeSourceRow(src, samples); err != nil {
					return i, err
				}
				continue
			}

			data := b.part.live[i]
			// No tombstones. Each compact source run holds independently
			// addressable native packed float chunks in timestamp order.
			ref := uint64(i + 1)
			row := binary.AppendUvarint(builder.dataRow[:0], ref)
			row = binary.AppendUvarint(row, 0)
			row = binary.AppendUvarint(row, uint64((len(data)-1)/floatPartChunkRows+1))
			j := uint64(0)
			for chunk := range slices.Chunk(data, floatPartChunkRows) {
				j++
				minimum, maximum := chunk[0].Timestamp, chunk[len(chunk)-1].Timestamp
				row = binary.AppendUvarint(row, j)
				row = binary.AppendUvarint(row, uint64(minimum)-uint64(d.SourceBounds.MinTime))
				row = binary.AppendUvarint(row, uint64(maximum)-uint64(minimum))
				row = append(row, byte(chunkenc.EncXOR)|packedSourceChunk)
				row = binary.AppendUvarint(row, uint64(len(chunk)))
				var err error
				packed, err = appendScalarSeriesRun(packed[:0], chunk)
				if err != nil {
					return i, err
				}
				row = binary.AppendUvarint(row, uint64(len(packed)))
				row = append(row, packed...)
			}
			builder.dataRow = row
			if len(builder.row) > v2part.MaxNameBytes {
				return i, errors.New("float row key exceeds limit")
			}
			run := run{
				Offset: builder.desc.DataRawBytes, Bytes: uint64(len(row)),
				MinMS: data[0].Timestamp, MaxMS: data[len(data)-1].Timestamp,
			}
			late := b.part.late[i]
			if short := ownerShortRow(len(data), run); short != 0 && late.Empty() {
				rows.membership.short[i] = short
			} else {
				samples = samples[:0]
				for _, p := range data {
					samples = append(samples, sample{Timestamp: p.Timestamp, Value: p.Value})
				}
				if err := rows.membership.add(ctx, i, run, samples, true, late); err != nil {
					return i, err
				}
			}
			builder.row = appendRunIndex(builder.row, run)
			rows.runs = append(rows.runs, run)
			if _, err := builder.data.Write(builder.dataRow); err != nil {
				return i, err
			}
			if _, err := builder.index.Write(builder.row); err != nil {
				return i, err
			}
			builder.desc.DataRawBytes += uint64(len(row))
			builder.desc.SourceRows++
			builder.desc.SourceChunks += uint64((len(data)-1)/floatPartChunkRows + 1)
			builder.recordSampleBounds(run.MinMS, run.MaxMS, len(data))
			for _, p := range data {
				if value.IsStaleNaN(p.Value) {
					builder.desc.Stale++
				}
			}
		}
		return len(b.part.keys), nil
	})
	if err != nil {
		return digest, rows, blob{}, err
	}
	membership, err := rows.membership.write(root)
	if indexed && err == nil {
		rows.index = compactFloatIndex(&index.index)
	}
	return digest, rows, membership, err
}

// OpenFloatSeal verifies a committed generation and pins the same files that
// the sealed reader uses for Select.
func OpenFloatSeal(ctx context.Context, dir string, id v2part.PartID, first, last uint64, indexed bool) (FloatSeal, error) {
	return openFloatSeal(ctx, dir, "", id, first, last, indexed, floatIntakeStream)
}

// OpenCheckpointFloatSeal checks a generation's manifest and part descriptors.
// The indexes and data are authenticated when a query first opens each part.
func OpenCheckpointFloatSeal(ctx context.Context, dir, indexes string, id v2part.PartID, first, last uint64, indexed bool) (FloatSeal, error) {
	return openFloatSeal(ctx, dir, indexes, id, first, last, indexed, floatIntakeStream)
}

// OpenCompactCheckpointFloatSeal defers canonical part loads even when the
// checkpoint omitted its derivative indexes. Queries rebuild them on demand.
func OpenCompactCheckpointFloatSeal(ctx context.Context, dir, indexes string, id v2part.PartID, first, last uint64, indexed bool) (FloatSeal, error) {
	return openFloatSealWithIndexPolicy(ctx, dir, indexes, id, first, last, indexed, true, floatIntakeStream)
}

func openFloatSeal(ctx context.Context, dir, indexes string, id v2part.PartID, first, last uint64, indexed bool, stream string) (FloatSeal, error) {
	return openFloatSealWithIndexPolicy(ctx, dir, indexes, id, first, last, indexed, false, stream)
}

func openFloatSealWithIndexPolicy(ctx context.Context, dir, indexes string, id v2part.PartID, first, last uint64, indexed, optionalIndex bool, stream string) (_ FloatSeal, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return FloatSeal{}, err
	}
	defer root.Close()
	m, digest, err := readFloatSealManifest(root, id, first, last, stream)
	if err != nil {
		return FloatSeal{}, err
	}
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return FloatSeal{}, err
	}
	expired, err := inspectFloatExpiry(root, entries, m, digest)
	if err != nil {
		return FloatSeal{}, err
	}
	seal := FloatSeal{blocks: make([]sealedBlock, 0, len(m.Parts)-len(expired.names)), manifestDigest: digest, expired: expired, labelBounds: m.LabelBounds}
	defer func() {
		if err != nil {
			err = errors.Join(err, seal.Close())
		}
	}()
	seen := make(map[string]bool, len(m.Parts))
	for _, name := range m.Parts {
		if _, dropped := expired.names[name]; dropped {
			continue
		}
		var digest v2part.Digest
		_, _ = hex.Decode(digest[:], []byte(name))
		part, err := root.OpenRoot(name)
		if err != nil {
			return FloatSeal{}, err
		}
		var p sealedPart
		var openErr error
		if indexes == "" {
			p, openErr = openFloatPart(ctx, part, digest, m.Source, indexed, nil)
		} else {
			p, openErr = deferFloatPart(part, filepath.Join(dir, name), indexes, digest, m.Source, indexed, optionalIndex)
		}
		if ref, ok := m.Membership[name]; ok && openErr == nil {
			p.membership, openErr = readOwnerMembership(ctx, part, p.desc, ref)
		}
		if openErr == nil {
			p.late, openErr = openFloatSealLate(ctx, part, m, name, p.desc)
		}
		if err := errors.Join(openErr, part.Close()); err != nil {
			if p.data != nil {
				err = errors.Join(err, p.data.Close())
			}
			return FloatSeal{}, err
		}
		if stream == floatIntakeStream {
			p.mapFloatIndex()
		}
		block := floatSealReadBlock(p, m.LabelBounds)
		if ref, ok := m.ArchiveBlocks[name]; ok {
			if err := block.setArchiveBlock(ref); err != nil {
				return FloatSeal{}, errors.Join(err, block.close())
			}
		}
		seal.blocks = append(seal.blocks, block)
		if err := validateFloatSealLabelBounds(p.desc, m.LabelBounds); err != nil {
			return FloatSeal{}, err
		}
		if stream == floatIntakeStream && seen[p.desc.Tenant] {
			return FloatSeal{}, errors.New("duplicate tenant in Prometheus seal")
		}
		seen[p.desc.Tenant] = true
	}
	if err := seal.bindArchive(m); err != nil {
		return FloatSeal{}, err
	}
	return seal, nil
}

func readFloatSealManifest(root *os.Root, id v2part.PartID, first, last uint64, stream string) (floatSealManifest, v2part.Digest, error) {
	f, err := root.Open(floatManifest)
	if err != nil {
		return floatSealManifest{}, v2part.Digest{}, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxInventoryBytes+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return floatSealManifest{}, v2part.Digest{}, err
	}
	m, err := parseFloatSealManifest(raw, id, first, last, stream)
	if err != nil {
		return m, v2part.Digest{}, err
	}
	return m, sha256.Sum256(raw), nil
}

// LocalFloatGenerationFirst reads the explicit sequence start when a
// recovered catalog has policy-authorized holes between local generations.
func LocalFloatGenerationFirst(dir string, id v2part.PartID, last uint64, archive bool) (uint64, error) {
	stream := floatIntakeStream
	if archive {
		stream = floatArchiveStream
	}
	m, err := localFloatGenerationManifest(dir, id, last, stream)
	return m.Source.MinOrder, err
}

func localFloatGenerationManifest(dir string, id v2part.PartID, last uint64, stream string) (floatSealManifest, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return floatSealManifest{}, err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, floatManifest, maxInventoryBytes)
	if err != nil {
		return floatSealManifest{}, err
	}
	var m struct{ Source v2part.Provenance }
	if err := json.Unmarshal(raw, &m); err != nil {
		return floatSealManifest{}, err
	}
	return parseFloatSealManifest(raw, id, m.Source.MinOrder, last, stream)
}

func parseFloatSealManifest(raw []byte, id v2part.PartID, first, last uint64, stream string) (floatSealManifest, error) {
	var m floatSealManifest
	if len(raw) > maxInventoryBytes {
		return floatSealManifest{}, errors.New("Prometheus seal manifest exceeds size limit")
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return floatSealManifest{}, err
	}
	want := v2part.Provenance{Incarnation: id, Stream: stream, MinOrder: first, MaxOrder: last, Seq: last}
	if m.Source != want || first == 0 || last < first {
		return floatSealManifest{}, errors.New("invalid or discontinuous Prometheus seal")
	}
	seen := make(map[string]struct{}, len(m.Parts))
	for _, name := range m.Parts {
		decoded, err := hex.DecodeString(name)
		if err != nil || len(decoded) != sha256.Size || name != hex.EncodeToString(decoded) {
			return floatSealManifest{}, fmt.Errorf("invalid float part digest %q", name)
		}
		if _, exists := seen[name]; exists {
			return floatSealManifest{}, fmt.Errorf("repeated float part digest %q", name)
		}
		seen[name] = struct{}{}
	}
	if m.LabelBounds != nil {
		if stream != floatIntakeStream || len(m.LabelBounds) != len(m.Parts) {
			return floatSealManifest{}, errors.New("invalid Prometheus seal label bounds")
		}
		for _, bounds := range m.LabelBounds {
			if bounds.MinTime >= bounds.MaxTime {
				return floatSealManifest{}, errors.New("empty Prometheus seal label bounds")
			}
		}
	}
	if m.ArchiveBlocks != nil {
		if stream != floatArchiveStream || len(m.ArchiveBlocks) != len(m.Parts) {
			return floatSealManifest{}, errors.New("invalid Prometheus archive block inventory")
		}
		for name := range m.ArchiveBlocks {
			if _, ok := seen[name]; !ok {
				return floatSealManifest{}, errors.New("archive block metadata without a part")
			}
		}
	}
	if m.VerifiedArchive != nil && (stream != floatArchiveStream || !m.VerifiedArchive.valid(first, last)) {
		return floatSealManifest{}, errors.New("invalid Prometheus archive verification")
	}
	for name, ref := range m.Membership {
		if _, ok := seen[name]; !ok || stream != floatIntakeStream {
			return floatSealManifest{}, errors.New("membership index without a writable part")
		}
		if ref.Name != ownerMembershipFile || ref.Bytes >= math.MaxInt || ref.Bytes < uint64(len(ownerMembershipMagic)) {
			return floatSealManifest{}, errors.New("invalid float seal membership index")
		}
	}
	for name, ref := range m.LateObjects {
		if _, ok := seen[name]; !ok || stream != floatIntakeStream || len(m.Late) != 0 ||
			ref.Name != floatLateName(ref.SHA256) || ref.Bytes < uint64(len(floatLateMagic)+3) || ref.Bytes >= math.MaxInt {
			return floatSealManifest{}, errFloatLate
		}
	}
	return m, nil
}

func openFloatSealLate(ctx context.Context, part *os.Root, m floatSealManifest, name string, desc partDescriptor) (map[int]prom.LateSamples, error) {
	if ref, ok := m.LateObjects[name]; ok {
		return readFloatLate(ctx, part, desc.SourceRows, ref)
	}
	return inlineFloatSealLate(m, desc)
}

func inlineFloatSealLate(m floatSealManifest, desc partDescriptor) (map[int]prom.LateSamples, error) {
	inline := m.Late[desc.Tenant]
	if len(inline) == 0 {
		return nil, nil
	}
	late := make(map[int]prom.LateSamples, len(inline))
	for row, times := range inline {
		if row < 0 || uint64(row) >= desc.SourceRows || len(times) == 0 {
			return nil, errors.New("invalid late sample row in Prometheus seal manifest")
		}
		late[row] = prom.NewLateSamples(times)
	}
	return late, nil
}

func openFloatPart(ctx context.Context, root *os.Root, digest v2part.Digest, source v2part.Provenance, indexed bool, built *sealedPart) (out sealedPart, err error) {
	p, err := openPart(root, digest)
	if err != nil {
		return sealedPart{}, err
	}
	defer func() {
		err = errors.Join(err, p.index.close())
		if err == nil {
			p.data.frames.dec.Close()
		} else {
			err = errors.Join(err, p.data.close())
			out = sealedPart{}
		}
	}()
	if p.desc.Source != source || p.desc.Series == 0 || p.desc.Series != p.desc.SourceRows {
		return sealedPart{}, errors.New("float part descriptor differs from seal")
	}
	if built == nil {
		out, err = decodeSealedRows(ctx, p, p.data.f, indexed)
		if err != nil {
			return sealedPart{}, err
		}
		if indexed {
			out.index = compactFloatIndex(out.index.(*queryIndex))
		}
	} else {
		// The rows were built from the same keys and offsets as the
		// staged index. Check the stored bytes without decoding them again.
		if uint64(len(built.runs)) != p.desc.SourceRows {
			return sealedPart{}, errors.New("float part descriptor differs from written rows")
		}
		if err := verifyCanonicalIndex(ctx, p.index); err != nil {
			return sealedPart{}, err
		}
		out = *built
		out.desc, out.data = p.desc, p.data.f
	}
	if err := out.verifyDataFrames(ctx); err != nil {
		return sealedPart{}, err
	}
	return out, nil
}

func validateFloatSealLabelBounds(desc partDescriptor, labelBounds map[string]sourceBounds) error {
	if labelBounds != nil {
		bounds, ok := labelBounds[desc.Tenant]
		if !ok || bounds.MinTime > desc.SourceBounds.MinTime || bounds.MaxTime != desc.SourceBounds.MaxTime {
			return errors.New("label bounds differ from Prometheus seal")
		}
	}
	return nil
}

func floatSealReadBlock(p sealedPart, labelBounds map[string]sourceBounds) sealedBlock {
	block := floatReadBlock(p.desc.Tenant, p.desc.SourceBounds, p)
	if bounds, ok := labelBounds[p.desc.Tenant]; ok {
		block.labelStart = &bounds.MinTime
	}
	return block
}

// InstallFloatSeal atomically replaces the already published head prefix.
// preserve counts the head blocks that arrived while this generation sealed.
func (r *Reader) InstallFloatSeal(seal FloatSeal, preserve int) {
	r.lockInventory()
	defer r.unlockInventory()
	if len(seal.labelBounds) != 0 || len(seal.blocks) != 0 {
		if r.floatSealEnds == nil {
			r.floatSealEnds = make(map[string]int64)
		}
		for tenant, bounds := range seal.labelBounds {
			r.noteFloatSealEnd(tenant, bounds.MaxTime)
		}
		// Older manifests supply a watermark while the part is present.
		for _, block := range seal.blocks {
			r.noteFloatSealEnd(block.manifest.Tenant, block.manifest.SourceBounds.MaxTime)
		}
	}
	split := len(r.blocks) - preserve
	kept := slices.Clone(r.blocks[split:])
	clear(r.blocks[r.floatSealed:])
	r.blocks = append(r.blocks[:r.floatSealed], seal.blocks...)
	r.floatSealed = len(r.blocks)
	r.blocks = append(r.blocks, kept...)
}

// RestoreFloatSealEnds seeds the writable label boundary when compact
// archives replace the original seal manifests.
func (r *Reader) RestoreFloatSealEnds(ends map[string]int64) {
	r.lockInventory()
	defer r.unlockInventory()
	r.floatSealEnds = ends
}

func (r *Reader) noteFloatSealEnd(tenant string, end int64) {
	if previous, ok := r.floatSealEnds[tenant]; !ok || previous < end {
		r.floatSealEnds[tenant] = end
	}
}
