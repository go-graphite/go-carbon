package v2daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

const promPendingBytes = 128 << 20

type PrometheusConfig struct {
	Path             string
	SealInterval     time.Duration
	SealMaxRows      int
	OutOfOrderWindow time.Duration
	Reader           prompart.ReaderOptions
}

type promRequest struct {
	tenant string
	batch  []prom.FloatSeries
}

type promWrite struct {
	promRequest
	result chan promWriteResult
}

type promWriteResult struct {
	rejected, err error
}

type promSealResult struct {
	seal prompart.FloatSeal
	last uint64
	err  error
}

// PrometheusStore owns the local RW1 journal and packed float parts. Its
// commit loop serializes admission, request offsets and head publication.
type PrometheusStore struct {
	reader  *prompart.Reader
	indexed bool
	root    *os.File
	id      v2part.PartID
	journal string
	parts   string
	encoder promJournalEncoder
	writer  inputlog.RequestGroupWriter
	writes  chan promWrite
	stop    chan struct{}
	done    chan struct{}
	closed  sync.Once
	err     error

	sequence, sealed uint64
	latest           promLatest
	tenantMax        map[string]int64
	window           time.Duration
	interval         time.Duration
	maxRows          int
	pending          map[string][]prom.FloatSeries
	rows, bytes      int
	pendingBlocks    int
	sealing          chan promSealResult
}

// OpenPrometheusStore replays the journal under the exclusive native root
// lock before the caller can start its listener.
func OpenPrometheusStore(ctx context.Context, cfg PrometheusConfig) (_ *PrometheusStore, err error) {
	if !filepath.IsAbs(cfg.Path) || cfg.OutOfOrderWindow < 0 || cfg.SealInterval < 0 || cfg.SealMaxRows < 0 {
		return nil, errors.New("invalid writable Prometheus owner configuration")
	}
	if err := cfg.Reader.Validate(); err != nil {
		return nil, err
	}
	if err := os.Mkdir(cfg.Path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	lock, err := v2root.Acquire(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("lock writable Prometheus owner: %w", err)
	}
	p := &PrometheusStore{
		reader: prompart.NewFloatReader(cfg.Reader), indexed: cfg.Reader.BlocksCacheBytes > 0 || cfg.Reader.PostingsCacheBytes > 0,
		root: lock, journal: filepath.Join(cfg.Path, "prometheus", "input-log"), parts: filepath.Join(cfg.Path, "prometheus", "parts"),
		latest:    promLatest{tokens: make(map[string]uint64), points: make(map[string]points.Point)},
		tenantMax: make(map[string]int64),
		window:    cfg.OutOfOrderWindow, interval: cfg.SealInterval, maxRows: cfg.SealMaxRows,
		writes: make(chan promWrite), stop: make(chan struct{}), done: make(chan struct{}),
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, p.reader.Close(), lock.Close())
			if p.encoder.zstd != nil {
				p.encoder.zstd.Close()
			}
		}
	}()
	for _, path := range []string{filepath.Join(cfg.Path, "restart.json"), filepath.Join(cfg.Path, v2root.NativeCatalogDir),
		prompart.ImportedRoot(cfg.Path)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				err = fmt.Errorf("writable Prometheus owner requires a dedicated root, found %q", path)
			}
			return nil, err
		}
	}
	if p.interval == 0 {
		p.interval = 10 * time.Second
	}
	if p.maxRows == 0 {
		p.maxRows = 128 << 10
	}
	for _, path := range []string{p.journal, p.parts} {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
	}
	p.id, err = openPrometheusID(filepath.Join(cfg.Path, "prometheus"))
	if err != nil {
		return nil, err
	}
	for _, path := range []string{p.journal, p.parts, filepath.Dir(p.journal), cfg.Path, filepath.Dir(cfg.Path)} {
		if err := syncPrometheusDir(path); err != nil {
			return nil, err
		}
	}
	p.encoder.zstd, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return nil, err
	}
	if err := p.recover(ctx); err != nil {
		return nil, err
	}
	go p.run()
	return p, nil
}

func openPrometheusID(dir string) (id v2part.PartID, err error) {
	name := filepath.Join(dir, "owner-id")
	raw, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		// A temporary ID is safe to remove. The directory is synced before
		// an owner can produce any journal groups or sealed parts.
		temp := name + ".tmp"
		if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
			return id, err
		}
		if _, err := rand.Read(id[:]); err != nil {
			return id, err
		}
		f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return id, err
		}
		if _, err = f.Write(id[:]); err == nil {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return id, err
		}
		return id, os.Rename(temp, name)
	}
	if err != nil {
		return id, err
	}
	if len(raw) != len(id) {
		return id, errors.New("invalid Prometheus owner ID")
	}
	copy(id[:], raw)
	if id == (v2part.PartID{}) {
		return id, errors.New("invalid Prometheus owner ID")
	}
	return id, nil
}

func syncPrometheusDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func promSequence(prefix string, n uint64) string { return fmt.Sprintf("%s-%020d", prefix, n) }

func promSequenceEntries(dir, prefix string, isDir bool, visit func(string, uint64) error) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name, temporary := strings.CutSuffix(entry.Name(), ".tmp")
		text, ok := strings.CutPrefix(name, prefix+"-")
		sequence, err := strconv.ParseUint(text, 10, 64)
		if !ok || err != nil || sequence == 0 || name != promSequence(prefix, sequence) || entry.IsDir() != isDir ||
			!isDir && !entry.Type().IsRegular() {
			return fmt.Errorf("invalid Prometheus journal or seal entry %q", entry.Name())
		}
		path := filepath.Join(dir, entry.Name())
		if temporary {
			if err := os.RemoveAll(path); err != nil {
				return err
			}
			continue
		}
		if err := visit(path, sequence); err != nil {
			return fmt.Errorf("recover Prometheus %s: %w", name, err)
		}
	}
	return syncPrometheusDir(dir)
}

func (p *PrometheusStore) recover(ctx context.Context) error {
	err := promSequenceEntries(p.parts, "seal", true, func(path string, last uint64) error {
		seal, err := prompart.OpenFloatSeal(ctx, path, p.id, p.sealed+1, last, p.indexed)
		if err == nil {
			p.reader.InstallFloatSeal(seal, 0)
			p.sealed = last
		}
		return err
	})
	if err != nil {
		return err
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(256<<20))
	if err != nil {
		return err
	}
	defer decoder.Close()
	var raw []byte
	var replay promJournalReplay
	err = promSequenceEntries(p.journal, "request", false, func(path string, first uint64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if first != p.sequence+1 {
			return fmt.Errorf("expected request offset %d", p.sequence+1)
		}
		records, err := inputlog.ReadRequestSegment(path, first)
		if err != nil {
			return err
		}
		last := first + uint64(len(records)) - 1
		if first <= p.sealed && last > p.sealed {
			return errors.New("Prometheus seal splits a durable request group")
		}
		var batches map[string][]prom.FloatSeries
		if first > p.sealed {
			batches = make(map[string][]prom.FloatSeries)
		}
		for _, record := range records {
			raw, err = decoder.DecodeAll(record, raw[:0])
			if err != nil {
				return err
			}
			err = replay.visit(raw, batches != nil, func(tenant string, name string, last points.Point, data []points.Point) {
				key := p.latest.encode(name)
				p.latest.note(key, last)
				if old, ok := p.tenantMax[tenant]; !ok || last.Timestamp > old {
					p.tenantMax[tenant] = last.Timestamp
				}
				if batches != nil {
					batches[tenant] = append(batches[tenant], prom.FloatSeries{Name: name, Data: data})
				}
			})
			if err != nil {
				return err
			}
		}
		p.sequence = last
		if batches != nil {
			if err := p.publishHead(batches); err != nil {
				return err
			}
			// A crash can leave more than one generation's worth of
			// unsealed groups. Recover them at the live seal boundary.
			if p.rows >= p.maxRows || p.bytes >= promPendingBytes {
				p.startSeal()
				p.finishSeal(<-p.sealing)
				return p.err
			}
		}
		return nil
	})
	if err == nil && p.sealed > p.sequence {
		err = errors.New("Prometheus seal is ahead of the durable journal")
	}
	return err
}

func (p *PrometheusStore) Reader() *prompart.Reader { return p.reader }

func (p *PrometheusStore) AppendPrometheus(ctx context.Context, tenant string, batch []prom.FloatSeries) (error, error) {
	w := promWrite{promRequest{tenant, batch}, make(chan promWriteResult, 1)}
	select {
	case <-p.stop:
		return nil, os.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.writes <- w:
	}
	// Once queued, an ambiguous client disconnect cannot cancel durability.
	result := <-w.result
	return result.rejected, result.err
}

func (p *PrometheusStore) run() {
	defer close(p.done)
	t := time.NewTicker(p.interval)
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			if p.sealing != nil {
				p.finishSeal(<-p.sealing)
			}
			p.startSeal()
			if p.sealing != nil {
				p.finishSeal(<-p.sealing)
			}
			return
		case result := <-p.sealing:
			p.finishSeal(result)
		case <-t.C:
			p.startSeal()
		case first := <-p.writes:
			var writes [inputlog.MaxRequestGroup]promWrite
			writes[0] = first
			n := 1
		drain:
			for n < len(writes) {
				select {
				case writes[n] = <-p.writes:
					n++
				default:
					break drain
				}
			}
			p.commit(writes[:n])
			if p.rows >= p.maxRows || p.bytes >= promPendingBytes {
				p.startSeal()
			}
		}
	}
}

func (p *PrometheusStore) commit(writes []promWrite) {
	if p.err == nil && p.sealing != nil && (p.rows >= p.maxRows || p.bytes >= promPendingBytes) {
		p.finishSeal(<-p.sealing)
		p.startSeal()
	}
	var rejected [inputlog.MaxRequestGroup]error
	if p.err == nil {
		batches := make(map[string][]prom.FloatSeries)
		accepted := make(map[string][]points.Point)
		payloads := make([][]byte, 0, len(writes))
		for i, w := range writes {
			req, reject, err := p.admitPrometheus(w.promRequest, accepted)
			rejected[i], p.err = reject, err
			if err != nil {
				break
			}
			if len(req.batch) == 0 {
				continue
			}
			payload, err := p.encoder.encode(req)
			if err != nil {
				p.err = err
				break
			}
			payloads = append(payloads, payload)
			batches[req.tenant] = append(batches[req.tenant], req.batch...)
		}
		if p.err == nil && len(payloads) != 0 {
			first := p.sequence + 1
			if err := p.writer.Write(filepath.Join(p.journal, promSequence("request", first)), first, payloads); err != nil {
				// A failed sync can have an uncertain outcome. Stop
				// accepting writes and let recovery decide the frontier.
				p.err = fmt.Errorf("commit Prometheus request group: %w", err)
			} else {
				p.sequence += uint64(len(payloads))
				p.err = p.publishHead(batches)
			}
		}
	}
	for i, write := range writes {
		write.result <- promWriteResult{rejected[i], p.err}
	}
}

func (p *PrometheusStore) publishHead(batches map[string][]prom.FloatSeries) error {
	view, count, err := prompart.PrepareFloatHead(batches)
	if err != nil {
		return err
	}
	p.reader.AppendFloatHead(view)
	p.pendingBlocks += count
	if p.pending == nil {
		p.pending = make(map[string][]prom.FloatSeries)
	}
	for tenant, batch := range batches {
		p.pending[tenant] = append(p.pending[tenant], batch...)
		for _, s := range batch {
			p.rows += len(s.Data)
			p.bytes += len(s.Name) + 32 + 16*len(s.Data)
		}
	}
	return nil
}

func (p *PrometheusStore) startSeal() {
	if p.err != nil || p.sealing != nil || p.rows == 0 {
		return
	}
	first, last, pending := p.sealed+1, p.sequence, p.pending
	p.pending, p.rows, p.bytes, p.pendingBlocks = nil, 0, 0, 0
	p.sealing = make(chan promSealResult, 1)
	go func(done chan<- promSealResult) {
		head, _, err := prompart.PrepareFloatHead(pending)
		var seal prompart.FloatSeal
		if err == nil {
			seal, err = prompart.PublishFloatSeal(context.Background(),
				filepath.Join(p.parts, promSequence("seal", last)), p.id, first, last, head, p.indexed)
		}
		done <- promSealResult{seal, last, err}
	}(p.sealing)
}

func (p *PrometheusStore) finishSeal(result promSealResult) {
	p.sealing = nil
	if result.err != nil {
		p.err = errors.Join(p.err, fmt.Errorf("seal Prometheus parts: %w", result.err))
		return
	}
	p.reader.InstallFloatSeal(result.seal, p.pendingBlocks)
	p.sealed = result.last
}

func (p *PrometheusStore) Close() error {
	p.closed.Do(func() {
		close(p.stop)
		<-p.done
		p.encoder.zstd.Close()
		p.err = errors.Join(p.err, p.reader.Close(), p.root.Close())
	})
	return p.err
}
