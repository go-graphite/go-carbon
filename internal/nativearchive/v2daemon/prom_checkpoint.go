package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	promCheckpointName           = "latest"
	promCheckpointMagic          = "GCPSEAL1"
	promCheckpointRetirableMagic = "GCPSEAL2"
	promCheckpointPinnedMagic    = "GCPSEAL3" // Portable groups also carry their journal SHA-256.
	promCheckpointLimit          = 256 << 20

	// Compress the local representation without changing the link digest or
	// the remote format. The frame may be slightly larger than its input.
	promCheckpointCompressedMagic = "GCPSEALZ"
	promCheckpointStoredLimit     = promCheckpointLimit + 1<<20

	// Group sizes use at most five bits. The high bit marks groups with
	// metadata, exemplars or head census changes to replay from the journal.
	promCheckpointAuxGroup byte = 0x80
)

var errPromCheckpoint = errors.New("invalid Prometheus seal checkpoint")

type promCheckpointDelta struct {
	tokenBase  int
	tokens     []string
	updates    []byte
	auxiliary  []byte
	tenantMax  map[string]int64
	groups     []promCheckpointGroup
	histograms map[string]*histogramwire.Histogram
}

type promCheckpointGroup struct {
	first     uint64
	auxiliary bool
	pin       v2part.Digest
}

func (p *PrometheusStore) takeCheckpoint() promCheckpointDelta {
	delta := p.delta
	delta.tokenBase = len(p.latest.tokens) - len(p.latest.newTokens)
	delta.tokens, delta.updates = p.latest.newTokens, p.latest.updates
	p.latest.newTokens, p.latest.updates = nil, nil
	delta.histograms = p.latest.histogramUpdates
	p.latest.histogramUpdates = nil
	p.delta = promCheckpointDelta{}
	return delta
}

func (p *PrometheusStore) checkpointDir(last uint64) string {
	return filepath.Join(p.checkpoints, promSequence("seal", last))
}

// The immutable part and its commit directory are durable before this file
// is published. The chain binds the incremental token IDs to the exact
// prefix that supplied them. A missing link invalidates the whole checkpoint.
func (p *PrometheusStore) writeCheckpoint(ctx context.Context, seal prompart.FloatSeal, first, last uint64, prior v2part.Digest, delta promCheckpointDelta) (v2part.Digest, error) {
	if p.checkpointStage != nil {
		p.checkpointStage("before-checkpoint")
	}
	var zero v2part.Digest
	portable := p.portableCheckpoint
	magic := promCheckpointMagic
	if portable {
		magic = promCheckpointRetirableMagic
		if p.reclaim != nil && p.archive.compact != nil && p.archive.compact.managed {
			magic = promCheckpointPinnedMagic
		}
	}
	header := append([]byte(magic), p.id[:]...)
	header = binary.LittleEndian.AppendUint64(header, first)
	header = binary.LittleEndian.AppendUint64(header, last)
	header = append(header, prior[:]...)
	manifest := seal.ManifestDigest()
	header = append(header, manifest[:]...)
	header = binary.AppendUvarint(header, uint64(delta.tokenBase))
	header = binary.AppendUvarint(header, uint64(len(delta.tokens)))
	for _, token := range delta.tokens {
		header = protowire.AppendString(header, token)
	}
	header = binary.AppendUvarint(header, uint64(len(delta.updates)))

	footer := binary.AppendUvarint(nil, uint64(len(delta.tenantMax)))
	for tenant, ts := range delta.tenantMax {
		footer = protowire.AppendString(footer, tenant)
		footer = binary.LittleEndian.AppendUint64(footer, uint64(ts))
	}
	footer = binary.AppendUvarint(footer, uint64(len(delta.groups)))
	if len(delta.groups) == 0 || delta.groups[0].first != first || last == math.MaxUint64 {
		return zero, errPromCheckpoint
	}
	for i, group := range delta.groups {
		start := group.first
		end := last + 1
		if i+1 < len(delta.groups) {
			end = delta.groups[i+1].first
		}
		if end <= start || end-start > inputlog.MaxRequestGroup {
			return zero, errPromCheckpoint
		}
		info, err := os.Stat(filepath.Join(p.journal, promSequence("request", start)))
		if err != nil {
			return zero, err
		}
		size := byte(end - start)
		if group.auxiliary {
			size |= promCheckpointAuxGroup
		}
		footer = append(footer, size)
		footer = binary.LittleEndian.AppendUint64(footer, uint64(info.Size()))
		footer = binary.LittleEndian.AppendUint64(footer, uint64(info.ModTime().UnixNano()))
		if magic == promCheckpointPinnedMagic {
			footer = append(footer, group.pin[:]...)
		}
	}
	if portable {
		footer = protowire.AppendBytes(footer, delta.auxiliary)
	}
	// Old float-only checkpoints have no extension and keep their format.
	if len(delta.histograms) != 0 {
		footer = binary.AppendUvarint(footer, uint64(len(delta.histograms)))
		for _, key := range slices.Sorted(maps.Keys(delta.histograms)) {
			footer = protowire.AppendString(footer, key)
			var raw []byte
			if h := delta.histograms[key]; h != nil {
				var err error
				raw, err = h.Marshal()
				if err != nil {
					return zero, err
				}
			}
			footer = protowire.AppendBytes(footer, raw)
		}
	}

	if len(header)+len(delta.updates)+len(footer)+sha256.Size > promCheckpointLimit {
		return zero, errors.New("Prometheus seal checkpoint exceeds size limit")
	}

	dir := p.checkpointDir(last)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return zero, err
	}
	compact := p.compactLocalCheckpoints()
	if !compact && p.writerCache == nil {
		if err := prompart.WriteFloatSealIndexes(ctx, dir, seal, portable); err != nil {
			return zero, err
		}
	}
	hash := sha256.New()
	for _, raw := range [][]byte{header, delta.updates, footer} {
		_, _ = hash.Write(raw)
	}
	sum := v2part.Digest(hash.Sum(nil))
	if err := p.publishCheckpoint(dir, compact, header, delta.updates, footer, sum[:]); err != nil {
		return zero, err
	}
	return sum, nil
}

func (p *PrometheusStore) compactLocalCheckpoints() bool {
	return p.retireJournal && p.journalLease == nil
}

func (p *PrometheusStore) publishCheckpoint(dir string, compressed bool, chunks ...[]byte) error {
	temp := filepath.Join(dir, promCheckpointName+".tmp")
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	if compressed {
		err = writeCompressedPromCheckpoint(f, chunks)
	} else {
		err = writePromCheckpointChunks(f, chunks)
	}
	if err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if p.checkpointStage != nil {
		p.checkpointStage("before-rename")
	}
	if err := os.Rename(temp, filepath.Join(dir, promCheckpointName)); err != nil {
		return err
	}
	if p.checkpointStage != nil {
		p.checkpointStage("after-rename")
	}
	if err := syncPrometheusDir(dir); err != nil {
		return err
	}
	return syncPrometheusDir(p.checkpoints)
}

func writePromCheckpointChunks(w io.Writer, chunks [][]byte) error {
	for _, raw := range chunks {
		if _, err := w.Write(raw); err != nil {
			return err
		}
	}
	return nil
}

var promCheckpointEncoders = sync.Pool{
	New: func() any {
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			panic(err) // The options above are constant and valid.
		}
		return encoder
	},
}

func writeCompressedPromCheckpoint(w io.Writer, chunks [][]byte) error {
	size := 0
	for _, chunk := range chunks {
		size += len(chunk)
	}
	header := binary.LittleEndian.AppendUint32([]byte(promCheckpointCompressedMagic), uint32(size))
	if _, err := w.Write(header); err != nil {
		return err
	}
	encoder := promCheckpointEncoders.Get().(*zstd.Encoder)
	defer promCheckpointEncoders.Put(encoder)
	encoder.ResetContentSize(w, int64(size))
	return errors.Join(writePromCheckpointChunks(encoder, chunks), encoder.Close())
}

func readPromCheckpoint(path string) (raw []byte, compressed bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	raw, err = io.ReadAll(io.LimitReader(f, promCheckpointStoredLimit+1))
	if err != nil || len(raw) > promCheckpointStoredLimit {
		return nil, false, errors.Join(err, errPromCheckpoint)
	}
	frame, compressed := bytes.CutPrefix(raw, []byte(promCheckpointCompressedMagic))
	if !compressed {
		return raw, false, nil
	}
	if len(frame) < 4 {
		return nil, true, errPromCheckpoint
	}
	size := binary.LittleEndian.Uint32(frame)
	if size > promCheckpointLimit {
		return nil, true, errPromCheckpoint
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(promCheckpointLimit),
		zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		return nil, true, err
	}
	defer decoder.Close()
	decoded, err := decoder.DecodeAll(frame[4:], make([]byte, 0, int(size)))
	if err != nil || len(decoded) != int(size) {
		return nil, true, errors.Join(err, errPromCheckpoint)
	}
	return decoded, true, nil
}

// An existing verified link can be rewritten independently: the inner
// checksum is still the digest named by its successor and retirement marker.
func (p *PrometheusStore) compactRetiredCheckpoint(last uint64, raw []byte, compressed bool) error {
	dir := p.checkpointDir(last)
	if !compressed {
		if err := p.publishCheckpoint(dir, true, raw); err != nil {
			return err
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		// Only the derived index and its interrupted-write temporary file
		// belong to this sweep.
		name := entry.Name()
		digest, ok := strings.CutSuffix(strings.TrimSuffix(name, ".tmp"), ".mmap")
		if !ok || len(digest) != 2*sha256.Size || entry.IsDir() {
			continue
		}
		if _, err := hex.DecodeString(digest); err != nil {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			return err
		}
		removed = true
		if p.checkpointStage != nil {
			p.checkpointStage("index-pruned")
		}
	}
	if removed {
		return syncPrometheusDir(dir)
	}
	return nil
}

type promCheckpointInput struct {
	raw []byte
	err error
}

func (in *promCheckpointInput) bytes(n int) []byte {
	if n < 0 || n > len(in.raw) {
		in.err = errPromCheckpoint
		return nil
	}
	b := in.raw[:n]
	in.raw = in.raw[n:]
	return b
}

func (in *promCheckpointInput) count(minBytes int) int {
	value, n := binary.Uvarint(in.raw)
	if n <= 0 || value > uint64((len(in.raw)-max(n, 0))/minBytes) {
		in.err = errPromCheckpoint
		return 0
	}
	in.raw = in.raw[n:]
	return int(value)
}

func (in *promCheckpointInput) text() []byte {
	return in.bytes(in.count(1))
}

func (p *PrometheusStore) restoreCheckpoint(ctx context.Context, seal prompart.FloatSeal, first, last uint64, journal []promRecoveryFile, auxiliary *promCheckpointAuxReplay) (int, error) {
	raw, compressed, err := readPromCheckpoint(filepath.Join(p.checkpointDir(last), promCheckpointName))
	if err != nil {
		return 0, err
	}
	return p.applyCheckpoint(ctx, seal, first, last, journal, auxiliary, raw, compressed)
}

func (p *PrometheusStore) applyCheckpoint(ctx context.Context, seal prompart.FloatSeal, first, last uint64, journal []promRecoveryFile, auxiliary *promCheckpointAuxReplay, raw []byte, compressed bool) (int, error) {
	return p.applyCheckpointManifest(ctx, seal.ManifestDigest(), first, last, journal, auxiliary, raw, compressed, nil)
}

func (p *PrometheusStore) applyCheckpointManifest(ctx context.Context, manifest v2part.Digest, first, last uint64, journal []promRecoveryFile, auxiliary *promCheckpointAuxReplay, raw []byte, compressed bool, boundary func(promCheckpointBoundary)) (int, error) {
	const header = len(promCheckpointMagic) + len(v2part.PartID{}) + 16 + 2*sha256.Size
	if len(raw) < header+sha256.Size || len(raw) > promCheckpointLimit {
		return 0, errPromCheckpoint
	}
	body := raw[:len(raw)-sha256.Size]
	sum := sha256.Sum256(body)
	if !bytes.Equal(sum[:], raw[len(body):]) {
		return 0, errPromCheckpoint
	}
	in := &promCheckpointInput{raw: body}
	magic := string(in.bytes(len(promCheckpointMagic)))
	pinned := magic == promCheckpointPinnedMagic
	portable := pinned || magic == promCheckpointRetirableMagic
	if (!portable && (magic != promCheckpointMagic || p.retireJournal || p.checkpointPrefix != "" || first <= p.retired.through)) ||
		last == math.MaxUint64 || !bytes.Equal(in.bytes(len(p.id)), p.id[:]) ||
		binary.LittleEndian.Uint64(in.bytes(8)) != first ||
		binary.LittleEndian.Uint64(in.bytes(8)) != last ||
		!bytes.Equal(in.bytes(sha256.Size), p.checkpointChain[:]) ||
		!bytes.Equal(in.bytes(sha256.Size), manifest[:]) {
		return 0, errPromCheckpoint
	}
	base, n := binary.Uvarint(in.raw)
	if n <= 0 || base != uint64(len(p.latest.tokens)) {
		return 0, errPromCheckpoint
	}
	in.raw = in.raw[n:]
	for range in.count(1) {
		token := string(in.text())
		if _, exists := p.latest.tokens[token]; exists || in.err != nil {
			return 0, errPromCheckpoint
		}
		p.latest.intern(token)
	}
	updates := &promCheckpointInput{raw: in.text()}
	for i := 0; len(updates.raw) != 0; i++ {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		key := updates.text()
		data := updates.bytes(16)
		if len(key) == 0 || updates.err != nil {
			return 0, errPromCheckpoint
		}
		point := points.Point{
			Timestamp: int64(binary.LittleEndian.Uint64(data)),
			Value:     math.Float64frombits(binary.LittleEndian.Uint64(data[8:])),
		}
		// Deltas only record advancing points. A checksummed link is tied
		// to the exact token table and prior updates by the chain.
		p.latest.setPoint(key, p.latest.points[string(key)].advance(point, promReceiptBatch{}))
	}
	for range in.count(9) {
		tenant := string(in.text())
		b := in.bytes(8)
		if in.err != nil || tenant == "" {
			return 0, errPromCheckpoint
		}
		p.noteTenantMax(tenant, int64(binary.LittleEndian.Uint64(b)), false)
	}

	groupBytes := 17
	if pinned {
		groupBytes += sha256.Size
	}
	groups := in.count(groupBytes)
	if in.err != nil || groups == 0 {
		return 0, errPromCheckpoint
	}
	expected := first
	var covered int
	var hasAuxiliary bool
	for range groups {
		group := in.bytes(groupBytes)
		if in.err != nil {
			return 0, errPromCheckpoint
		}
		size := uint64(group[0] &^ promCheckpointAuxGroup)
		if size == 0 || size > inputlog.MaxRequestGroup || expected > last || size > last-expected+1 ||
			expected <= p.retired.through && size-1 > p.retired.through-expected {
			return 0, errPromCheckpoint
		}
		if boundary != nil {
			b := promCheckpointBoundary{first: expected, size: size, bytes: binary.LittleEndian.Uint64(group[1:])}
			if pinned {
				copy(b.pin[:], group[17:])
			}
			boundary(b)
		}
		groupAuxiliary := group[0]&promCheckpointAuxGroup != 0
		hasAuxiliary = hasAuxiliary || groupAuxiliary
		if covered < len(journal) && journal[covered].sequence == expected {
			file := journal[covered]
			info, err := os.Stat(file.path)
			if err != nil {
				return 0, err
			}
			if uint64(info.Size()) != binary.LittleEndian.Uint64(group[1:]) ||
				last > p.checkpointRemote && uint64(info.ModTime().UnixNano()) != binary.LittleEndian.Uint64(group[9:]) {
				return 0, fmt.Errorf("%w: journal group %d changed", errPromCheckpoint, expected)
			}
			if !portable && groupAuxiliary {
				if err := auxiliary.restore(p, file, size); err != nil {
					return 0, err
				}
			}
			covered++
			if p.fullCheckpoint != nil && covered < len(journal) && journal[covered].sequence != expected+size {
				return 0, fmt.Errorf("%w: journal group %d crosses a checkpoint boundary", errPromCheckpoint, expected)
			}
		} else if p.fullCheckpoint != nil || !portable || expected > p.retired.through ||
			covered < len(journal) && journal[covered].sequence < expected {
			return 0, fmt.Errorf("%w: missing journal group %d", errPromCheckpoint, expected)
		}
		expected += size
	}
	if portable {
		data := in.text()
		if in.err != nil || hasAuxiliary != (len(data) != 0) {
			return 0, errPromCheckpoint
		}
		if err := p.restoreCheckpointAuxiliary(ctx, data); err != nil {
			return 0, err
		}
	}
	if len(in.raw) != 0 {
		for range in.count(2) {
			key, raw := in.text(), in.text()
			last, exists := p.latest.points[string(key)]
			if !exists || in.err != nil {
				return 0, errPromCheckpoint
			}
			var h *histogramwire.Histogram
			if len(raw) != 0 {
				h = new(histogramwire.Histogram)
				if err := h.Unmarshal(raw); err != nil || h.Timestamp != last.Timestamp {
					return 0, errPromCheckpoint
				}
			}
			p.latest.setHistogram(key, h, false)
		}
	}
	if expected != last+1 || len(in.raw) != 0 || in.err != nil ||
		last == p.retired.through && sum != p.retired.digest {
		return 0, errPromCheckpoint
	}
	p.checkpointChain = sum
	if p.compactLocalCheckpoints() && last <= p.retired.through {
		if err := p.compactRetiredCheckpoint(last, raw, compressed); err != nil {
			zapwriter.Logger("prometheus").Warn("compact retired Prometheus checkpoint", zap.Uint64("last", last), zap.Error(err))
		}
	}
	return covered, nil
}

func (p *PrometheusStore) noteTenantMax(tenant string, ts int64, checkpoint bool) {
	if old, ok := p.tenantMax[tenant]; ok && ts <= old {
		return
	}
	p.tenantMax[tenant] = ts
	if checkpoint {
		if p.delta.tenantMax == nil {
			p.delta.tenantMax = make(map[string]int64)
		}
		p.delta.tenantMax[tenant] = ts
	}
}

// Copy the journal's auxiliary records without its sealed sample payloads.
// Their original order preserves metadata arrival, the exemplar ring and
// head census transitions.
func appendPromCheckpointAuxiliary(dst []byte, req promRequest) []byte {
	record := protowire.AppendString(nil, req.tenant)
	return protowire.AppendBytes(dst, appendPromJournalAuxiliary(record, req))
}

func (p *PrometheusStore) restoreCheckpointAuxiliary(ctx context.Context, data []byte) error {
	in := &promCheckpointInput{raw: data}
	replay := promJournalReplay{ruler: p.restoreRulerReceipt}
	for len(in.raw) != 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		record := in.text()
		_, n := protowire.ConsumeString(record)
		if in.err != nil || n < 0 || n >= len(record) || record[n] != promJournalAuxiliary {
			return errPromCheckpoint
		}
		err := replay.visit(record, false, nil, func(tenant string, batch publicprom.AuxiliaryBatch, arrival int64) {
			p.aux.apply(tenant, batch, arrival)
		}, p.restorePromHead)
		if err != nil {
			return err
		}
	}
	return nil
}
