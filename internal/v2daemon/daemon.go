// Package v2daemon wires producer-local catalogs and journals to the numeric core.
// It is an offline experiment; receiver ownership is separate work.
package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/go-graphite/go-carbon/internal/partlog"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2recv"
	"github.com/go-graphite/go-carbon/points"
	"golang.org/x/sync/errgroup"
)

// Config is fixed for the lifetime of a store. Layer is 0 (numeric), 1 (names)
// or 3 (rollups over L0 run files); there is no producer journal. Each
// producer has one caller, including Drain.
type Config struct {
	// BaselinePath names a verified converted native checkpoint, installed once
	// before core publication, journal replay, or admission.
	BaselinePath string

	Layer, Producers, Shards, MaxPendingRows int
	GroupInterval                            time.Duration
	SealInterval                             time.Duration
	PublishInterval                          time.Duration
	MaintenanceInterval                      time.Duration
	SealMaxRows                              int
	YoungPartBytes                           uint64
	// KeepBaseRows writes raw base rows next to layer-3 archive records. Only
	// tests and the fixed-corpus verifier set it; production never does.
	KeepBaseRows bool
	Hooks        v2core.Hooks
	// Mirror receives each drained application batch before core submission
	// (classic dual write; the classic engine's own input log recovers it).
	// Each producer calls serially; different producers may call concurrently.
	// The callback must finish consuming its borrowed batches before returning.
	Mirror func(int, []v2core.Batch) error
	// Prepare runs under the root lock before opening core or replaying input.
	Prepare func() error
	// MaxCoreRows bounds each core owner's staging buffer. Zero retains the
	// experiment default; small correctness fixtures can bound their memory.
	MaxCoreRows int
	// L0Dir holds layer-3 L0 run files outside root, e.g. on tmpfs: they need
	// to outlive a kill -9, not a reboot (a clean stop seals them). Empty keeps
	// them under root. Open claims it for root (claimL0Dir).
	L0Dir string
	// FutureLimit refuses TCP points stamped more than this after their
	// batch's admission clock, before they reach L0. Zero keeps every point.
	FutureLimit time.Duration
}

// Store owns core and its serial producers. Stop all producers before Close.
// Producer methods share no daemon mutex. Core owns all physical data layout.
type Store struct {
	Core      *v2core.Engine
	Producers []*Producer
	cfg       Config
	lock      *os.File
	l0Dir     string // claimed outside L0 directory, released by a clean Close
}
type packet struct {
	out     *v2core.Outbox // direct L3 applications
	rows    []v2core.Row
	batches []v2core.Batch
	cursor  uint64
	seal    bool
}

// Producer owns its pending rows and the packets it hands to core. Names live
// in the store dictionary; only a store without one keeps a producer catalog.
type Producer struct {
	engine                          *v2core.Engine
	mirror                          func(int, []v2core.Batch) error
	index, count, layer, maxPending int
	catalog                         *partlog.NameCatalog
	packets                         []packet
	outboxes                        []*v2core.Outbox            // free; one in steady intake
	applications                    []*v2core.ApplicationPolicy // by local ID: catalog ID (catalogPolicies) or dictionary bind order (bind)
	legacyL0                        bool                        // loaded a version-1 L0 batch: retireCatalog seals first
	cursor                          uint64
	applyOrder                      uint64
	journalDir                      string
	pendingRows                     int
	nextSync                        time.Time
	interval                        time.Duration
	failed                          error
	ForcedGroups                    uint64
	CatalogSyncTime, CoreSubmitTime time.Duration
}

func coreConfig(c Config) v2core.Config {
	maxRows := c.MaxCoreRows
	if maxRows == 0 {
		maxRows = 2 << 20
	}
	return v2core.Config{L0: c.Layer == 3, L0Dir: c.L0Dir, SealInterval: c.SealInterval, PublishInterval: c.PublishInterval, MaintenanceInterval: c.MaintenanceInterval, SealMaxRows: c.SealMaxRows, YoungPartBytes: c.YoungPartBytes, KeepBaseRows: c.KeepBaseRows, Rollups: c.Layer == 3, JournalIdentity: "core-first-fixed-v1", Producers: c.Producers, Shards: c.Shards, Owners: c.Shards, MaxRows: maxRows, PartitionSeconds: 86400, AppendParts: true, RawCodec: "run1"}
}

// Open recovers durable journal layers through the normal core write queues.
func Open(root string, c Config) (*Store, error) { return openWithHooks(root, c, c.Hooks) }

func openWithHooks(root string, c Config, hooks v2core.Hooks) (*Store, error) {
	// One recovery worker per scheduler CPU: each producer replays serially, so
	// a lower cap (32) left two thirds of a 96-CPU host idle during replay. The
	// existing per-producer core queues retain their ordinary admission budget.
	return openWithRecoveryWorkers(root, c, hooks, runtime.GOMAXPROCS(0))
}

func openWithRecoveryWorkers(root string, c Config, hooks v2core.Hooks, workers int) (*Store, error) {
	if c.Mirror != nil && c.Layer != 3 {
		return nil, errors.New("classic mirror requires the rollup layer")
	}

	if c.Layer < 0 || c.Layer > 3 || c.Layer == 2 || c.Producers < 1 || c.Shards < 1 {
		return nil, errors.New("invalid layer or geometry")
	}
	if c.MaxPendingRows == 0 {
		c.MaxPendingRows = 1 << 20
	}
	if c.MaxPendingRows < 1 {
		return nil, errors.New("invalid pending limit")
	}
	if c.GroupInterval == 0 {
		c.GroupInterval = time.Second
	}
	if c.GroupInterval < 0 {
		return nil, errors.New("invalid group interval")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, existed, upgrade, err := lockRoot(root, c)
	if err != nil {
		return nil, err
	}
	if c.Layer == 3 && c.L0Dir != "" {
		if err := claimL0Dir(c.L0Dir, root, !existed); err != nil {
			_ = lock.Close()
			return nil, fmt.Errorf("v2 L0 dir: %w", err)
		}
	}
	if c.Prepare != nil {
		if err := c.Prepare(); err != nil {
			_ = lock.Close()
			return nil, err
		}
	}
	baselineOrder, err := installBaseline(root, c)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	// Merges wait until every producer has replayed; replay seals stay append-only.
	cc := coreConfig(c)
	cc.DeferMerges = true
	e, err := v2core.Open(filepath.Join(root, "placement-group-00000001", "core"), cc, hooks)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	s := &Store{Core: e, cfg: c, lock: lock}
	if c.Layer == 3 {
		s.l0Dir = c.L0Dir
	}
	// Register admission sinks serially; each recovery worker exclusively owns one producer.
	for i := 0; i < c.Producers; i++ {
		p := &Producer{applyOrder: baselineOrder, engine: e, index: i, count: c.Producers, layer: c.Layer, maxPending: c.MaxPendingRows, interval: c.GroupInterval, nextSync: time.Now().Add(c.GroupInterval)}
		p.mirror = c.Mirror
		s.Producers = append(s.Producers, p)
	}
	// Intake has not started, so journal and L0 recovery use the same
	// committed owner cursors.
	var frontiers [][]uint64
	if c.Layer == 3 {
		frontiers = e.DurableFrontiers()
	}
	group, ctx := errgroup.WithContext(context.Background())
	group.SetLimit(max(1, min(workers, c.Producers)))
	for i, p := range s.Producers {
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if c.Layer == 0 {
				return nil
			}
			p.journalDir = filepath.Join(root, "placement-group-00000001", "journal", fmt.Sprintf("producer-%03d", i))
			var err error
			if c.Layer == 3 {
				err = p.recoverL0(frontiers)
			} else {
				err = p.openCatalog()
			}
			if err != nil {
				p.failed = err
				return fmt.Errorf("recover producer %d: %w", i, err)
			}
			return nil
		})
	}
	// Join every worker before closing catalogs, queues or the root lock.
	if err := group.Wait(); err != nil {
		_ = s.Close()
		return nil, err
	}
	if c.Layer == 3 {
		// Continue each producer's order above every loaded application. An
		// owner's frontier is the last order of each producer it sealed.
		// Packed IDs keep the same producer throughout replay. Orders and
		// durable frontiers still apply to every batch, including cache hits.
		packedProducers := make(map[uint64]int)
		err := e.LoadL0(func(owner int, b *v2core.Batch) (bool, error) {
			packed := v2core.IsPackedID(b.ID)
			producer, cached := packedProducers[b.ID]
			if !cached {
				var err error
				producer, err = l0Producer(e, b.ID, c.Producers)
				if err != nil {
					return false, err
				}
				if packed {
					packedProducers[b.ID] = producer
				}
			}
			p := s.Producers[producer]
			p.applyOrder = max(p.applyOrder, b.Order)
			p.cursor = p.applyOrder
			if b.Order <= frontiers[owner][producer] {
				return false, nil
			}
			if packed {
				return true, nil
			}
			p.legacyL0 = true
			if err := p.openCatalog(); err != nil {
				return false, err
			}
			return true, p.upgradeL0Batch(b)
		})
		if err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("load L0 run files: %w", err)
		}
	}
	if upgrade {
		if err := upgradeRestartVersion(root, c, e.ReconcileDictionary); err != nil {
			_ = s.Close()
			return nil, err
		}
	}
	e.ResumeMerges()
	if e.Dictionary() != nil {
		for _, p := range s.Producers {
			if err := p.retireCatalog(); err != nil {
				_ = s.Close()
				return nil, fmt.Errorf("retire producer %d catalog: %w", p.index, err)
			}
		}
	}
	return s, nil
}

// dictStore reports a producer whose names live in the store dictionary
// alone: it writes no catalog, and its local IDs are process-local bind order.
func (p *Producer) dictStore() bool { return p.layer == 3 && p.engine.Dictionary() != nil }

// retireCatalog upgrades a dictionary store that still has the catalog of an
// older build, once: every catalog name is admitted into the dictionary
// (appended if missing) under its stored policy, the dictionary is synced,
// a seal makes any version-1 L0 the catalog mapped durable, and only then is
// the catalog renamed away and removed. A kill before the rename repeats the
// mapping, which finds every name already present; a kill after it leaves a
// directory nothing reads, removed at the next open.
func (p *Producer) retireCatalog() error {
	if p.journalDir == "" {
		return nil
	}
	dir, gone := filepath.Join(p.journalDir, "catalog"), filepath.Join(p.journalDir, "catalog.retired")
	if err := os.RemoveAll(gone); err != nil {
		return err
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := p.openCatalog(); err != nil {
		return err
	}
	if err := p.engine.Dictionary().Sync(); err != nil {
		return p.fail(err)
	}
	if p.legacyL0 {
		if err := p.Flush(); err != nil {
			return err
		}
	}
	err := p.catalog.Close()
	p.catalog, p.applications, p.legacyL0 = nil, nil, false
	if err != nil {
		return p.fail(err)
	}
	if err := os.Rename(dir, gone); err != nil {
		return p.fail(err)
	}
	if err := syncDir(p.journalDir); err != nil {
		return p.fail(err)
	}
	return p.fail(os.RemoveAll(gone))
}

// openCatalog runs on the producer's serial caller, on recovery only if a
// live L0 data needs names. Core parts remain authoritative for sealed data.
func (p *Producer) openCatalog() error {
	if p.catalog != nil {
		return nil
	}
	var err error
	if p.layer == 3 {
		recovery := p.engine.NewPolicyRecovery()
		binding := &catalogPolicies{p: p, recovery: recovery}
		p.catalog, err = partlog.OpenNameCatalog(filepath.Join(p.journalDir, "catalog"), binding)
		if err == nil {
			err = recovery.Finish()
		}
		binding.recovery = nil
	} else {
		p.catalog, err = partlog.OpenNameCatalog(filepath.Join(p.journalDir, "catalog"))
	}
	return p.fail(err)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
func (p *Producer) fail(err error) error {
	if err != nil && p.failed == nil {
		p.failed = err
	}
	return p.failed
}

// l0Producer returns the producer whose order an L0 batch carries. A
// NumericID encodes it; a packed dictionary ID names the metric, and the
// receiver routes each name to producer OwnerFor(name).
func l0Producer(e *v2core.Engine, id uint64, producers int) (int, error) {
	if !v2core.IsPackedID(id) {
		return int((id - 1) % uint64(producers)), nil
	}
	name, ok := e.PackedName(id)
	if !ok {
		return 0, fmt.Errorf("L0 application %#x has no dictionary name", id)
	}
	return v2recv.OwnerFor(name, producers), nil
}

// upgradeL0Batch maps a version-1 L0 batch's catalog NumericID to the
// identity the catalog binding admitted for that local ID (its packed
// dictionary ID once the store has a dictionary). The file stays until a
// durable seal covers it, so a kill before then maps it again.
func (p *Producer) upgradeL0Batch(b *v2core.Batch) error {
	if v2core.IsPackedID(b.ID) {
		return nil
	}
	local := (b.ID-1)/uint64(p.count) + 1
	if local >= uint64(len(p.applications)) || p.applications[local] == nil {
		return fmt.Errorf("L0 application %d has no catalog entry", b.ID)
	}
	id := p.applications[local].ID()
	for i := range b.Points {
		b.Points[i].ID = id + (b.Points[i].ID - b.ID)
	}
	b.ID = id
	return nil
}

// NumericID is an injective mapping of persisted stream-local IDs. It is not a hash.
func NumericID(local uint64, producer, producers int) uint64 {
	return (local-1)*uint64(producers) + uint64(producer) + 1
}

// AppendNumeric is the L0 control and does not admit names or journal input.
func (p *Producer) AppendNumeric(rows []v2core.Row) error {
	if p.failed != nil {
		return p.failed
	}
	if p.layer != 0 {
		return p.fail(errors.New("numeric append requires layer zero"))
	}
	p.cursor += uint64(len(rows))
	return p.fail(p.engine.Append(p.index, rows, p.cursor, false))
}

// appendNamed resolves every name through the durable catalog. Returned
// success only accepts memory. Inputs are borrowed for this call only. Sequence is the exact per-name input order supplied by caller.
func (p *Producer) appendNamed(names []string, data []points.Point, sequence []uint64) error {
	if p.failed != nil {
		return p.failed
	}
	if p.layer == 3 {
		return p.fail(errors.New("rollups require original AppendApplications groups"))
	}
	if p.layer == 0 || len(names) != len(data) || len(names) != len(sequence) || len(names) == 0 || len(names) > 32768 {
		return p.fail(errors.New("invalid named batch"))
	}
	rows := make([]v2core.Row, len(names))
	ids, err := p.catalog.InternBatch(names, nil)
	if err != nil {
		return p.fail(err)
	}
	for i, id := range ids {
		rows[i] = v2core.Row{ID: NumericID(id, p.index, p.count), Time: data[i].Timestamp, Bits: math.Float64bits(data[i].Value), Seq: sequence[i]}
	}
	p.cursor += uint64(len(data))
	p.pendingRows += len(data)
	p.packets = append(p.packets, packet{rows: rows, cursor: p.cursor})
	if p.pendingRows >= p.maxPending {
		p.ForcedGroups++
		return p.Drain()
	}
	return nil
}

// Append is the named layer's intake (raw TCP owners on layer 1).
func (p *Producer) Append(names []string, _ []uint64, data []points.Point, sequence []uint64, _ int64) error {
	return p.appendNamed(names, data, sequence)
}

// Seal queues a core barrier. L1 syncs new catalog entries then submits it;
// L3 hands it to core with the next drain.
func (p *Producer) Seal() error {
	if p.failed != nil {
		return p.failed
	}
	if p.cursor == 0 {
		return nil
	}
	if p.layer == 0 {
		return p.fail(p.engine.Append(p.index, nil, p.cursor, true))
	}
	p.packets = append(p.packets, packet{cursor: p.cursor, seal: true})
	if p.layer == 1 || !time.Now().Before(p.nextSync) {
		return p.Drain()
	}
	return nil
}

// Drain syncs the catalog, writes the dictionary IDs of new names, then sends the exact queued order to core. On
// layer 3 core writes it to L0 run files at its next publication.
func (p *Producer) Drain() error {
	if p.failed != nil {
		return p.failed
	}
	if p.layer == 0 {
		return nil
	}
	if len(p.packets) == 0 {
		return nil
	}
	start := time.Now()
	if p.catalog != nil {
		if err := p.catalog.Sync(); err != nil {
			return p.fail(err)
		}
	}
	// New names got their packed dictionary IDs at admission; the drain
	// writes their records to the dictionary log before core sees their
	// points, without an fsync (the next seal syncs them, before a part
	// names an ID).
	if d := p.engine.Dictionary(); d != nil {
		if err := d.Write(); err != nil {
			return p.fail(err)
		}
	}
	p.CatalogSyncTime += time.Since(start)
	start = time.Now()
	for _, packet := range p.packets {
		if len(packet.batches) > 0 && p.mirror != nil {
			if err := p.mirror(p.index, packet.batches); err != nil {
				return p.fail(err)
			}
		}
		var err error
		switch {
		case packet.out != nil:
			// The outbox comes back empty, holding the arrays owners released.
			err = p.engine.AppendOutboxPipelined(p.index, packet.out, packet.cursor, packet.seal)
			p.outboxes = append(p.outboxes, packet.out)
		case packet.batches != nil || p.layer == 3:
			err = p.engine.AppendBatchesPipelined(p.index, packet.batches, packet.cursor, packet.seal)
		default:
			err = p.engine.AppendPipelined(p.index, packet.rows, packet.cursor, packet.seal)
		}
		if err != nil {
			return p.fail(err)
		}
	}
	p.CoreSubmitTime += time.Since(start)
	clear(p.packets)
	p.packets = p.packets[:0]
	p.pendingRows = 0
	p.nextSync = time.Now().Add(p.interval)
	return nil
}

// Close drains stopped producers and closes their resources even after an error.
func (s *Store) Close() error {
	var result error
	for _, p := range s.Producers {
		result = errors.Join(result, p.Drain())
		if p.catalog != nil {
			result = errors.Join(result, p.catalog.Close())
			p.catalog = nil
		}
	}
	if s.Core != nil {
		result = errors.Join(result, s.Core.Close())
		s.Core = nil
	}
	if result == nil && s.l0Dir != "" {
		result = releaseL0Dir(s.l0Dir)
	}
	if s.lock != nil {
		result = errors.Join(result, s.lock.Close())
		s.lock = nil
	}
	return result
}

const l0Marker = "store"

// claimL0Dir binds an L0 directory outside root to this store: a marker names
// the root that owns it, so two stores never share one. A new store (no
// restart.json before this open) drops run files a wiped store at the same
// root left; no frontier or catalog here can resolve them.
func claimL0Dir(dir, root string, fresh bool) error {
	abs, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	marker := filepath.Join(dir, l0Marker)
	f, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		_, err = f.WriteString(abs)
		err = errors.Join(err, f.Close())
	} else if os.IsExist(err) {
		var b []byte
		if b, err = os.ReadFile(marker); err == nil && string(b) != abs {
			err = fmt.Errorf("%s belongs to store %s, not %s", dir, b, abs)
		}
	}
	if err != nil || !fresh {
		return err
	}
	owners, err := filepath.Glob(filepath.Join(dir, "owner-*"))
	for _, o := range owners {
		err = errors.Join(err, os.RemoveAll(o))
	}
	return err
}

// releaseL0Dir removes a cleanly closed store's L0 directory. Close sealed
// every run file, so it holds only empty owner directories and the marker; any
// file left keeps the directory and its claim.
func releaseL0Dir(dir string) error {
	owners, err := filepath.Glob(filepath.Join(dir, "owner-*"))
	if err != nil {
		return err
	}
	for _, o := range owners {
		if os.Remove(o) != nil {
			return nil
		}
	}
	if err = os.Remove(filepath.Join(dir, l0Marker)); err != nil && !os.IsNotExist(err) {
		return err
	}
	_ = os.Remove(dir) // kept if something else lives there
	return nil
}
