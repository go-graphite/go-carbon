package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	promCheckpointName  = "latest"
	promCheckpointMagic = "GCPSEAL1"
	promCheckpointLimit = 256 << 20

	// Group sizes use at most five bits. The high bit marks groups with
	// metadata, exemplars or head census changes to replay from the journal.
	promCheckpointAuxGroup byte = 0x80
)

var errPromCheckpoint = errors.New("invalid Prometheus seal checkpoint")

type promCheckpointDelta struct {
	tokenBase  int
	tokens     []string
	updates    []byte
	tenantMax  map[string]int64
	groups     []promCheckpointGroup
	histograms map[string]*histogramwire.Histogram
}

type promCheckpointGroup struct {
	first     uint64
	auxiliary bool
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
	var zero v2part.Digest
	header := append([]byte(promCheckpointMagic), p.id[:]...)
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
	if err := prompart.WriteFloatSealIndexes(ctx, dir, seal); err != nil {
		return zero, err
	}
	temp := filepath.Join(dir, promCheckpointName+".tmp")
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return zero, err
	}
	defer os.Remove(temp)
	hash := sha256.New()
	out := io.MultiWriter(f, hash)
	for _, raw := range [][]byte{header, delta.updates, footer} {
		if _, err = out.Write(raw); err != nil {
			break
		}
	}
	sum := v2part.Digest(hash.Sum(nil))
	if err == nil {
		_, err = f.Write(sum[:])
	}
	if err == nil {
		err = filesync.File(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return zero, err
	}
	if err := os.Rename(temp, filepath.Join(dir, promCheckpointName)); err != nil {
		return zero, err
	}
	if err := syncPrometheusDir(dir); err != nil {
		return zero, err
	}
	return sum, syncPrometheusDir(p.checkpoints)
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
	f, err := os.Open(filepath.Join(p.checkpointDir(last), promCheckpointName))
	if err != nil {
		return 0, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, promCheckpointLimit+1))
	if err != nil {
		return 0, err
	}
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
	manifest := seal.ManifestDigest()
	if string(in.bytes(len(promCheckpointMagic))) != promCheckpointMagic ||
		!bytes.Equal(in.bytes(len(p.id)), p.id[:]) ||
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
		p.latest.setPoint(key, p.latest.points[string(key)].advance(point, 0))
	}
	for range in.count(9) {
		tenant := string(in.text())
		b := in.bytes(8)
		if in.err != nil || tenant == "" {
			return 0, errPromCheckpoint
		}
		p.noteTenantMax(tenant, int64(binary.LittleEndian.Uint64(b)), false)
	}

	groups := in.count(17)
	if in.err != nil || groups == 0 || groups > len(journal) {
		return 0, errPromCheckpoint
	}
	expected := first
	for i, file := range journal[:groups] {
		group := in.bytes(17)
		if in.err != nil {
			return 0, errPromCheckpoint
		}
		size := uint64(group[0] &^ promCheckpointAuxGroup)
		if file.sequence != expected || size == 0 || size > inputlog.MaxRequestGroup ||
			expected > last || size > last-expected+1 {
			return 0, errPromCheckpoint
		}
		info, err := os.Stat(file.path)
		if err != nil {
			return 0, err
		}
		if uint64(info.Size()) != binary.LittleEndian.Uint64(group[1:]) ||
			uint64(info.ModTime().UnixNano()) != binary.LittleEndian.Uint64(group[9:]) {
			return 0, fmt.Errorf("%w: journal group %d changed", errPromCheckpoint, i)
		}
		if group[0]&promCheckpointAuxGroup != 0 {
			if err := auxiliary.restore(p, file, size); err != nil {
				return 0, err
			}
		}
		expected += size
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
	if expected != last+1 || len(in.raw) != 0 || in.err != nil {
		return 0, errPromCheckpoint
	}
	p.checkpointChain = sum
	return groups, nil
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
