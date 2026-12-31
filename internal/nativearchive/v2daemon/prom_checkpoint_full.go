package v2daemon

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	promFullCheckpointMagic        = "GCPSFUL1"
	promCompactFullMagic           = "GCPSFUL2"
	promFullCheckpointHeader       = len(promFullCheckpointMagic) + len(v2part.PartID{}) + 8 + 3*sha256.Size
	promFullCheckpointCatalogBytes = 2*sha256.Size + 8
)

// A full base restores the same durable state as replaying the portable
// checkpoints through Through. Receipt activity, resident counts and rate
// caches have the same cold-start semantics as the legacy replay.
type promFullCheckpoint struct {
	prompart.IntakeCheckpointBase
	manifest v2part.Digest
	image    *promCheckpointImage
	offset   int64
}

func (full promFullCheckpoint) stateReader() *io.SectionReader {
	return io.NewSectionReader(full.image, full.offset, full.image.Size()-full.offset-sha256.Size)
}

func parsePromFullCheckpoint(ctx context.Context, image *promCheckpointImage, scope v2part.Digest, owner v2part.PartID) (promFullCheckpoint, error) {
	var full promFullCheckpoint
	size := image.Size()
	if size <= int64(promFullCheckpointHeader+sha256.Size) || size > prompart.MaxIntakeCheckpointBaseBytes {
		return full, errPromCheckpoint
	}
	var header [promFullCheckpointHeader + promFullCheckpointCatalogBytes]byte
	if _, err := image.ReadAt(header[:promFullCheckpointHeader], 0); err != nil {
		return full, err
	}
	in := &promCheckpointInput{raw: header[:promFullCheckpointHeader]}
	magic := string(in.bytes(len(promFullCheckpointMagic)))
	if (magic != promFullCheckpointMagic && magic != promCompactFullMagic) ||
		!bytes.Equal(in.bytes(len(scope)), scope[:]) || !bytes.Equal(in.bytes(len(owner)), owner[:]) {
		return full, fmt.Errorf("%w: full checkpoint scope", errPromCheckpoint)
	}
	full.Through = in.uint64()
	copy(full.Link[:], in.bytes(sha256.Size))
	copy(full.manifest[:], in.bytes(sha256.Size))
	full.offset = int64(promFullCheckpointHeader)
	if magic == promCompactFullMagic {
		if size <= int64(len(header))+sha256.Size {
			return full, errPromCheckpoint
		}
		raw := header[promFullCheckpointHeader:]
		if _, err := image.ReadAt(raw, full.offset); err != nil {
			return full, err
		}
		full.offset += promFullCheckpointCatalogBytes
		in.raw = raw
		full.Compact = true
		copy(full.Catalog.Scope[:], in.bytes(sha256.Size))
		copy(full.Catalog.Root[:], in.bytes(sha256.Size))
		full.Catalog.Through = in.uint64()
		full.FirstLoose = full.Catalog.Through + 1
	}

	bodyBytes := size - sha256.Size
	hash := sha256.New()
	if _, err := io.Copy(promCheckpointContextWriter{ctx, hash}, io.NewSectionReader(image, 0, bodyBytes)); err != nil {
		return full, err
	}
	var trailer [sha256.Size]byte
	if _, err := image.ReadAt(trailer[:], bodyBytes); err != nil {
		return full, err
	}
	if !bytes.Equal(hash.Sum(nil), trailer[:]) {
		return full, errPromCheckpoint
	}
	hash.Write(trailer[:])
	full.Digest = v2part.Digest(hash.Sum(nil))
	full.image = image
	if in.err != nil || !full.Valid() || full.manifest == (v2part.Digest{}) {
		return promFullCheckpoint{}, errPromCheckpoint
	}
	return full, nil
}

func (in *promCheckpointInput) uint64() uint64 {
	raw := in.bytes(8)
	if raw == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(raw)
}

func writeFullCheckpointHeader(out *promCheckpointImageOutput, scope v2part.Digest, owner v2part.PartID,
	last uint64, link, manifest v2part.Digest, anchor prompart.IntakeCatalogAnchor,
) {
	if anchor == (prompart.IntakeCatalogAnchor{}) {
		out.bytes([]byte(promFullCheckpointMagic))
	} else {
		out.bytes([]byte(promCompactFullMagic))
	}
	out.bytes(scope[:])
	out.bytes(owner[:])
	out.uint64(last)
	out.bytes(link[:])
	out.bytes(manifest[:])
	if anchor != (prompart.IntakeCatalogAnchor{}) {
		out.bytes(anchor.Scope[:])
		out.bytes(anchor.Root[:])
		out.uint64(anchor.Through)
	}
}

func (p *PrometheusStore) encodeFullCheckpoint(ctx context.Context, scope v2part.Digest, last uint64, manifest v2part.Digest, anchor prompart.IntakeCatalogAnchor) (*promCheckpointImage, error) {
	return writePromCheckpointImage(ctx, p.checkpoints, func(out *promCheckpointImageOutput) {
		writeFullCheckpointHeader(out, scope, p.id, last, p.checkpointChain, manifest, anchor)
		p.writeFullCheckpointState(out)
	})
}

func (p *PrometheusStore) writeFullCheckpointState(out *promCheckpointImageOutput) {
	out.uint64(uint64(p.aux.capacity))
	out.count(len(p.latest.names))
	for _, token := range p.latest.names {
		out.text(token)
		if out.err != nil {
			return
		}
	}
	out.count(len(p.latest.keys))
	for _, key := range p.latest.keys {
		last := p.latest.points[key]
		out.text(key)
		out.uint64(uint64(last.Timestamp))
		out.uint64(math.Float64bits(last.Value))
		var encoded []byte
		if h := p.latest.histograms[key]; h != nil {
			var err error
			encoded, err = h.Marshal()
			if err != nil {
				out.err = err
				return
			}
		}
		out.data(encoded)
		if out.err != nil {
			return
		}
	}

	out.count(len(p.tenantMax))
	for _, tenant := range slices.Sorted(maps.Keys(p.tenantMax)) {
		out.text(tenant)
		out.uint64(uint64(p.tenantMax[tenant]))
	}
	out.count(len(p.heads))
	for _, tenant := range slices.Sorted(maps.Keys(p.heads)) {
		head := p.heads[tenant]
		out.text(tenant)
		out.uint64(uint64(head.minimum))
		out.uint64(uint64(head.floor))
		out.count(len(head.exceptions))
		for _, key := range slices.Sorted(maps.Keys(head.exceptions)) {
			state := head.exceptions[key]
			out.text(key)
			out.byte(byte(state.kind))
			out.uint64(uint64(state.ordered))
			out.uint64(uint64(state.latest))
			if out.err != nil {
				return
			}
		}
	}

	p.writeFullCheckpointAux(out)
	if out.err == nil {
		p.writeFullCheckpointRuler(out)
	}
}

func (p *PrometheusStore) writeFullCheckpointAux(out *promCheckpointImageOutput) {
	out.count(len(p.aux.tenants))
	for _, tenant := range slices.Sorted(maps.Keys(p.aux.tenants)) {
		t := p.aux.tenants[tenant]
		out.text(tenant)
		out.uint64(uint64(t.swept))
		count := 0
		for _, variants := range t.metadata {
			count += len(variants)
		}
		out.count(count)
		for _, name := range slices.Sorted(maps.Keys(t.metadata)) {
			variants := t.metadata[name]
			metadata := slices.SortedFunc(maps.Keys(variants), func(a, b publicprom.MetricMetadata) int {
				return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.Help, b.Help), cmp.Compare(a.Unit, b.Unit))
			})
			for _, m := range metadata {
				out.uint64(uint64(variants[m].arrival))
				out.data(publicprom.AppendAuxiliary(nil, publicprom.AuxiliaryBatch{Metadata: []publicprom.MetricMetadata{m}}))
				if out.err != nil {
					return
				}
			}
		}

		// Encode the ring in eviction order. Rebuild the per-series index
		// directly since historical exemplars need not pass fresh admission.
		out.count(len(t.exemplars))
		for i := range t.exemplars {
			ex := t.exemplars[(t.next+i)%len(t.exemplars)]
			out.data(publicprom.AppendAuxiliary(nil, publicprom.AuxiliaryBatch{
				Series: []publicprom.ExemplarSeries{{Labels: ex.labels, Exemplars: []publicprom.Exemplar{ex.value}}},
			}))
			if out.err != nil {
				return
			}
		}
	}
}

func (p *PrometheusStore) writeFullCheckpointRuler(out *promCheckpointImageOutput) {
	groups := slices.SortedFunc(maps.Keys(p.rulerGenerations), func(a, b promRulerGroup) int {
		return cmp.Or(strings.Compare(a.tenant, b.tenant), bytes.Compare(a.group[:], b.group[:]))
	})
	out.count(len(groups))
	for _, group := range groups {
		generation := p.rulerGenerations[group]
		out.text(group.tenant)
		batches := slices.SortedFunc(maps.Keys(generation.batches), func(a, b promRulerBatch) int {
			return cmp.Or(cmp.Compare(a.tick, b.tick), cmp.Compare(a.ordinal, b.ordinal))
		})
		out.count(len(batches))
		for _, batch := range batches {
			r := promRulerReceipt{result: generation.batches[batch]}
			r.stamp.Group, r.stamp.Epoch = group.group, generation.epoch
			r.stamp.Tick, r.stamp.Batch = batch.tick, batch.ordinal
			out.data(appendPromRulerReceipt(nil, &r))
			if out.err != nil {
				return
			}
		}
	}
}

func (p *PrometheusStore) applyFullCheckpoint(ctx context.Context, full promFullCheckpoint) error {
	in := newPromCheckpointImageInput(full.stateReader())
	var key, data []byte
	if in.uint64() != uint64(p.aux.capacity) {
		return fmt.Errorf("%w: full checkpoint exemplar capacity differs", errPromCheckpoint)
	}
	for i := range in.count(1) {
		if i%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		data = in.data(data)
		token := string(data)
		if _, exists := p.latest.tokens[token]; in.err != nil || exists {
			return errPromCheckpoint
		}
		p.latest.intern(token)
	}
	for i := range in.count(18) {
		if i%4096 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		key = in.data(key)
		ts, value := int64(in.uint64()), math.Float64frombits(in.uint64())
		data = in.data(data)
		if _, exists := p.latest.points[string(key)]; in.err != nil || exists || !p.validFullCheckpointKey(key) {
			return errPromCheckpoint
		}
		p.latest.setPoint(key, promLatestPoint{Point: points.Point{Timestamp: ts, Value: value}})
		if len(data) != 0 {
			h := new(histogramwire.Histogram)
			if err := h.Unmarshal(data); err != nil || h.Timestamp != ts {
				return errPromCheckpoint
			}
			p.latest.setHistogram(key, h, false)
		}
	}
	for range in.count(9) {
		data = in.data(data)
		tenant := string(data)
		ts := int64(in.uint64())
		if _, exists := p.tenantMax[tenant]; in.err != nil || tenant == "" || exists {
			return errPromCheckpoint
		}
		p.tenantMax[tenant] = ts
	}
	for range in.count(18) {
		data = in.data(data)
		tenant := string(data)
		minimum, floor := int64(in.uint64()), int64(in.uint64())
		if in.err != nil || tenant == "" || p.heads[tenant] != nil || minimum < floor {
			return errPromCheckpoint
		}
		head := &promHeadCensus{recorded: true, minimum: minimum, floor: floor}
		p.heads[tenant] = head
		for range in.count(18) {
			key = in.data(key)
			kind, err := in.ReadByte()
			if err != nil {
				return errPromCheckpoint
			}
			state := promHeadSeries{ordered: int64(in.uint64()), latest: int64(in.uint64())}
			if in.err != nil || !p.validFullCheckpointKey(key) ||
				!activityTenantKey(string(key), promTenantPrefix(tenant), p.latest.names) ||
				head.exceptions[string(key)].kind != promHeadOrdinary {
				return errPromCheckpoint
			}
			state.kind = promHeadSeriesKind(kind)
			if state.kind == 0 || state.kind > promHeadCompacted {
				return errPromCheckpoint
			}
			head.set(string(key), state)
		}
	}
	if err := p.readFullCheckpointAux(ctx, in); err != nil {
		return err
	}
	if err := p.readFullCheckpointRuler(ctx, in); err != nil {
		return err
	}
	if in.err != nil || in.remaining != 0 {
		return errPromCheckpoint
	}
	p.checkpointChain = full.Link
	return ctx.Err()
}

func (p *PrometheusStore) validFullCheckpointKey(key []byte) bool {
	if len(key) == 0 {
		return false
	}
	for len(key) != 0 {
		id, n := binary.Uvarint(key)
		if n <= 0 || n != protowire.SizeVarint(id) || id >= uint64(len(p.latest.names)) {
			return false
		}
		key = key[n:]
	}
	return true
}

func (p *PrometheusStore) readFullCheckpointAux(ctx context.Context, in *promCheckpointImageInput) error {
	var data []byte
	for range in.count(11) {
		if err := ctx.Err(); err != nil {
			return err
		}
		data = in.data(data)
		tenant := string(data)
		swept := int64(in.uint64())
		if in.err != nil || tenant == "" || p.aux.tenants[tenant] != nil {
			return errPromCheckpoint
		}
		t := &promAuxTenant{metadata: make(map[string]map[publicprom.MetricMetadata]promMetadataSeen), swept: swept}
		for range in.count(9) {
			arrival := int64(in.uint64())
			data = in.data(data)
			batch, err := publicprom.DecodeAuxiliary(data)
			if in.err != nil || err != nil || len(batch.Metadata) != 1 || len(batch.Series) != 0 {
				return errPromCheckpoint
			}
			m := batch.Metadata[0]
			variants := t.metadata[m.MetricFamilyName]
			if variants == nil {
				variants = make(map[publicprom.MetricMetadata]promMetadataSeen)
				t.metadata[m.MetricFamilyName] = variants
			}
			if _, exists := variants[m]; exists || t.bytes+metadataSize(m) > promMetadataBytes {
				return errPromCheckpoint
			}
			variants[m] = promMetadataSeen{arrival: arrival}
			t.bytes += metadataSize(m)
		}

		count := in.count(1)
		if count > p.aux.capacity {
			return errPromCheckpoint
		}
		if count != 0 {
			t.latest = make(map[string]int)
		}
		for range count {
			data = in.data(data)
			batch, err := publicprom.DecodeAuxiliary(data)
			if in.err != nil || err != nil || len(batch.Metadata) != 0 ||
				len(batch.Series) != 1 || len(batch.Series[0].Exemplars) != 1 {
				return errPromCheckpoint
			}
			series := batch.Series[0]
			name := auxiliarySeriesName(tenant, series.Labels)
			t.latest[name] = len(t.exemplars)
			t.exemplars = append(t.exemplars, promExemplar{name: name, labels: series.Labels, value: series.Exemplars[0]})
		}
		if count < p.aux.capacity {
			t.next = count
		}
		p.aux.tenants[tenant] = t
	}
	return nil
}

func (p *PrometheusStore) readFullCheckpointRuler(ctx context.Context, in *promCheckpointImageInput) error {
	var data []byte
	for range in.count(2) {
		if err := ctx.Err(); err != nil {
			return err
		}
		data = in.data(data)
		tenant := string(data)
		count := in.count(1)
		if in.err != nil || tenant == "" || count == 0 {
			return errPromCheckpoint
		}
		var previous *promRulerReceipt
		for range count {
			data = in.data(data)
			r, err := decodePromRulerReceipt(data)
			if in.err != nil || err != nil {
				return errPromCheckpoint
			}
			if previous == nil {
				if p.rulerGenerations[promRulerGroup{tenant: tenant, group: r.stamp.Group}] != nil {
					return errPromCheckpoint
				}
			} else if r.stamp.Group != previous.stamp.Group || r.stamp.Epoch != previous.stamp.Epoch {
				return errPromCheckpoint
			}
			if err := p.restoreRulerReceipt(tenant, r); err != nil {
				return err
			}
			previous = r
		}
	}
	return nil
}

type promCheckpointBoundary struct {
	first, size, bytes uint64
	pin                v2part.Digest
}

type promRetirementDraft struct {
	groups   []prompart.IntakeRetiredGroup
	previous *promCheckpointImage
}

func (p *PrometheusStore) readFullCheckpoint(ctx context.Context, base prompart.IntakeCheckpointBase) (_ promFullCheckpoint, err error) {
	file, err := createPromCheckpointImage(p.checkpoints)
	if err != nil {
		return promFullCheckpoint{}, err
	}
	defer func() {
		if err != nil {
			file.Close()
		}
	}()
	if err := p.blockPublication.publisher.ReadIntakeCheckpointBase(ctx, p.checkpointPrefix, p.id, base, file); err != nil {
		return promFullCheckpoint{}, err
	}
	size, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return promFullCheckpoint{}, err
	}
	image := &promCheckpointImage{SectionReader: io.NewSectionReader(file, 0, size), file: file, digest: base.Digest}
	return p.parseFullCheckpointBase(ctx, image, base)
}

func (p *PrometheusStore) parseFullCheckpointBase(ctx context.Context, image *promCheckpointImage, base prompart.IntakeCheckpointBase) (promFullCheckpoint, error) {
	full, err := parsePromFullCheckpoint(ctx, image, p.checkpointScope, p.id)
	if err != nil {
		return promFullCheckpoint{}, err
	}
	// Older managed bases keep the catalog binding only in the owner record.
	if !full.Compact && !base.Compact {
		full.Catalog, full.FirstLoose = base.Catalog, base.FirstLoose
	}
	if full.IntakeCheckpointBase != base {
		return promFullCheckpoint{}, fmt.Errorf("%w: full checkpoint differs from owner anchor", errPromCheckpoint)
	}
	return full, nil
}

// The offline verifier's full-base is installed with the recovery state.
// Keep the writer's newer cache independent of that recovery snapshot.
const promWriterFullCheckpointName = "writer-full-base"

// A warm writer may use its local copy only for the exact owner-pinned
// base. An interrupted install or a damaged cache falls back to the origin.
func (p *PrometheusStore) readWriterFullCheckpoint(ctx context.Context, base prompart.IntakeCheckpointBase) (promFullCheckpoint, error) {
	if p.writerCache != nil && base.Compact {
		for _, name := range [...]string{promWriterFullCheckpointName, promFullCheckpointName} {
			if err := ctx.Err(); err != nil {
				return promFullCheckpoint{}, err
			}
			file, err := os.Open(filepath.Join(p.checkpoints, name))
			if err != nil {
				continue
			}
			info, err := file.Stat()
			if err == nil && info.Mode().IsRegular() {
				image := &promCheckpointImage{SectionReader: io.NewSectionReader(file, 0, info.Size()), file: file}
				if full, err := p.parseFullCheckpointBase(ctx, image, base); err == nil {
					return full, nil
				}
			}
			file.Close()
		}
	}
	return p.readFullCheckpoint(ctx, base)
}

func (p *PrometheusStore) newFullCheckpointState() *PrometheusStore {
	return &PrometheusStore{
		id: p.id, checkpointPrefix: p.checkpointPrefix, checkpoints: p.checkpoints, checkpointScope: p.checkpointScope,
		latest:    promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
		tenantMax: make(map[string]int64), heads: make(map[string]*promHeadCensus),
		aux: promAuxiliary{tenants: make(map[string]*promAuxTenant), capacity: p.aux.capacity, recovering: true},
	}
}

// Prepare the state in isolation from the live head. The older base and all
// succeeding sealed links must join the owner-pinned checkpoint digest.
func (p *PrometheusStore) prepareFullCheckpoint(ctx context.Context, frontier prompart.IntakeCheckpointFrontier, retirement *promRetirementDraft, anchor prompart.IntakeCatalogAnchor) (*promCheckpointImage, v2part.Digest, error) {
	state := p.newFullCheckpointState()
	state.checkpointRemote = frontier.Checkpoint
	state.retired = promJournalRetirement{through: frontier.Checkpoint, digest: frontier.Digest}

	if p.writerCache != nil {
		// The cache can prune older links before the compact base covers
		// them. Reuse the authenticated checkpoint reader with private
		// recovery state and the frontier pinned by checkpointMu.
		state.blockPublication, state.journalLease = p.blockPublication, p.journalLease
		defer state.recoveryCheckpointCodec.Close()
	}
	if frontier.Base.Through != 0 {
		full, err := p.readWriterFullCheckpoint(ctx, frontier.Base)
		if err != nil {
			return nil, v2part.Digest{}, err
		}
		if retirement != nil {
			retirement.previous = full.image
		} else {
			defer full.image.close()
		}
		if anchor != (prompart.IntakeCatalogAnchor{}) && frontier.Checkpoint == full.Through {
			return p.rebindFullCheckpoint(ctx, full, anchor)
		}
		if err := state.applyFullCheckpoint(ctx, full); err != nil {
			return nil, v2part.Digest{}, err
		}
	}
	seals, err := promCommittedFiles(p.parts, "seal")
	if err != nil {
		return nil, v2part.Digest{}, err
	}
	last := frontier.Base.Through
	var manifest v2part.Digest
	var boundary promCheckpointBoundary
	for _, file := range seals {
		if file.sequence <= last || file.sequence > frontier.Checkpoint {
			continue
		}
		raw, _, err := state.readWriterCheckpoint(ctx, file.sequence)
		if err != nil {
			return nil, v2part.Digest{}, err
		}
		link, err := parsePromCheckpointLink(raw, p.id, file.sequence)
		if err != nil {
			return nil, v2part.Digest{}, err
		}
		if _, err := state.applyCheckpointManifest(ctx, link.manifest, last+1, file.sequence, nil, nil, raw, false, func(group promCheckpointBoundary) {
			boundary = group
			if retirement != nil {
				retirement.groups = append(retirement.groups, prompart.IntakeRetiredGroup{
					First: group.first, Last: group.first + group.size - 1, Bytes: group.bytes,
				})
			}
		}); err != nil {
			return nil, v2part.Digest{}, err
		}
		last, manifest = file.sequence, link.manifest
	}
	if last != frontier.Checkpoint || state.checkpointChain != frontier.Digest {
		return nil, v2part.Digest{}, fmt.Errorf("%w: full checkpoint did not reach committed seal", errPromCheckpoint)
	}
	if err := p.verifyFullCheckpointBoundary(ctx, last, boundary); err != nil {
		return nil, v2part.Digest{}, err
	}
	image, err := state.encodeFullCheckpoint(ctx, p.checkpointScope, last, manifest, anchor)
	return image, manifest, err
}

// Several catalog ranges can reach the same admission checkpoint. Rebind
// the existing snapshot without decoding or copying the head.
func (p *PrometheusStore) rebindFullCheckpoint(ctx context.Context, full promFullCheckpoint, anchor prompart.IntakeCatalogAnchor) (*promCheckpointImage, v2part.Digest, error) {
	image, err := writePromCheckpointImage(ctx, p.checkpoints, func(out *promCheckpointImageOutput) {
		writeFullCheckpointHeader(out, p.checkpointScope, p.id, full.Through, full.Link, full.manifest, anchor)
		if out.err == nil {
			_, out.err = io.Copy(out.buf, full.stateReader())
		}
	})
	return image, full.manifest, err
}

func (p *PrometheusStore) verifyFullCheckpointBoundary(ctx context.Context, last uint64, boundary promCheckpointBoundary) error {
	frame, err := p.journalLease.Read(ctx, promSequence("request", boundary.first))
	if err != nil {
		return err
	}
	records, err := inputlog.ParseRequestSegment(frame, boundary.first)
	if err != nil || uint64(len(records)) != boundary.size || uint64(len(frame)) != boundary.bytes ||
		boundary.first+boundary.size-1 != last {
		return fmt.Errorf("%w: full checkpoint splits a journal group", errPromCheckpoint)
	}
	return nil
}

// A managed catalog must have verified the entire range through the target
// seal before it can enable root publication. Observe without catalog
// coverage continues to use the legacy owner records.
func (p *PrometheusStore) publishFullCheckpoint(ctx context.Context, catalogThrough uint64) error {
	if (!p.remoteRetention.Enabled() && p.reclaim == nil) || catalogThrough == 0 {
		return nil
	}
	outbox := p.blockPublication
	outbox.checkpointMu.Lock()
	defer outbox.checkpointMu.Unlock()
	// Leave intake and lease renewal free while the checkpoint publisher
	// holds P at the selected seal. A stalled preparation releases the hold.
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	frontier := p.journalLease.CheckpointFrontier()
	if frontier.Checkpoint <= frontier.Base.Through || frontier.Checkpoint > catalogThrough {
		return nil
	}
	var anchor prompart.IntakeCatalogAnchor
	if outbox.catalog != nil {
		var err error
		anchor, err = outbox.publisher.VerifiedCatalogAnchor(ctx, outbox.catalog.prefix, p.id)
		if err != nil {
			return err
		}
		if anchor.Through < frontier.Checkpoint {
			return nil
		}
	}
	var retirement *promRetirementDraft
	if p.reclaim != nil {
		retirement = new(promRetirementDraft)
		defer func() { retirement.previous.close() }()
	}
	image, manifest, err := p.prepareFullCheckpoint(ctx, frontier, retirement, prompart.IntakeCatalogAnchor{})
	if err != nil {
		return err
	}
	defer image.close()
	base := prompart.IntakeCheckpointBase{Through: frontier.Checkpoint, Link: frontier.Digest, Digest: image.digest, Catalog: anchor, FirstLoose: frontier.Base.FirstLoose}
	if retirement != nil {
		if err := p.stageProofRebase(ctx, frontier, base, manifest, retirement); err != nil {
			return err
		}
	}
	if err := outbox.publisher.PutIntakeCheckpointBase(ctx, p.checkpointPrefix, p.id, base, manifest, image.SectionReader); err != nil {
		return err
	}
	if err := outbox.publisher.ReadIntakeCheckpointBase(ctx, p.checkpointPrefix, p.id, base, io.Discard); err != nil {
		return err
	}
	if err := p.journalLease.Check(ctx); err != nil {
		return err
	}
	if outbox.catalog != nil {
		return outbox.publisher.CommitCatalogCheckpointBase(ctx, outbox.catalog.prefix, p.journalLease, frontier, base)
	}
	return p.journalLease.CommitCheckpointBase(ctx, frontier, base)
}

func (p *PrometheusStore) stageProofRebase(ctx context.Context, frontier prompart.IntakeCheckpointFrontier,
	base prompart.IntakeCheckpointBase, manifest v2part.Digest, retirement *promRetirementDraft,
) error {
	var links []prompart.IntakeRetiredLink
	if base.Through > frontier.Base.Through {
		if err := p.walkIntakeCheckpoints(ctx, frontier, func(ref prompart.IntakeRetiredLink, _ prompart.IntakeCheckpointIncrement, _ []byte) error {
			links = append(links, ref)
			return nil
		}); err != nil {
			return err
		}
	}
	var previous *io.SectionReader
	if retirement.previous != nil {
		previous = retirement.previous.SectionReader
	}
	return p.reclaim.Stage(ctx, frontier, base, manifest, retirement.groups, links, previous)
}
