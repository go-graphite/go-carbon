package v2daemon

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// The seal directories are the durable outbox. Only the seal worker's
// completed frontier is eligible. The upload worker can lag the writable
// owner's local head and journal.
type promBlockPublication struct {
	publisher    *prompart.S3BlockPublisher
	target       atomic.Uint64
	through      atomic.Uint64
	checkpoint   atomic.Uint64
	checkpointMu sync.Mutex
	stop         func()
	catalog      *promCatalogPublication
}

type promCatalogPublication struct {
	prefix      string
	through     uint64 // Owned by the publication worker, then by close.
	retireSeals bool
}

// Notify the publisher after delivering the local seal result. A previous
// seal worker can report late if the owner has already started another seal.
func (p *promBlockPublication) noteSeal(last uint64) {
	for target := p.target.Load(); target < last; target = p.target.Load() {
		if p.target.CompareAndSwap(target, last) {
			return
		}
	}
}

func (p *PrometheusStore) openBlockPublication(cfg PrometheusConfig) error {
	if cfg.BlockS3 == nil {
		return nil
	}
	upload := *cfg.BlockS3
	upload.CompactDataStorageClass = cfg.CompactDataStorageClass
	if err := prompart.ValidateS3CatalogPublication(upload.CatalogPrefix, cfg.RemoteRetention); err != nil {
		return err
	}
	upload.Read.Metrics = p.metrics
	upload.VerifyWriterChecksums = cfg.WriterSealCacheBytes > 0 && cfg.CompactCatalogPrefix != ""
	publisher, err := prompart.OpenS3BlockPublisher(upload, p.reader, cfg.Reader)
	if err != nil {
		return err
	}
	p.blockPublication = &promBlockPublication{publisher: publisher}
	if upload.CatalogPrefix != "" {
		p.blockPublication.catalog = &promCatalogPublication{prefix: upload.CatalogPrefix}
	}
	p.blockPublication.checkpoint.Store(p.checkpointRemote)
	if cfg.WriterSealCacheBytes > 0 {
		p.blockPublication.through.Store(p.checkpointRemote)
	}
	return nil
}

// A locally compacted seal has lost its canonical payload. Check its
// matching remote commit before recovery can prune any archived inputs.
func (p *PrometheusStore) verifyArchivedPublications(ctx context.Context) error {
	if p.blockPublication == nil || p.archive.through == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	outbox := p.blockPublication
	after := p.archive.compactRestoredThrough
	if p.fullCheckpoint != nil && p.fullCheckpoint.FirstLoose != 0 {
		after = max(after, p.fullCheckpoint.FirstLoose-1)
	}
	if p.archive.through <= after {
		return nil
	}
	if err := p.publishSeals(ctx, outbox.publisher, after, p.archive.through, nil); err != nil {
		return fmt.Errorf("open archived Prometheus seal publication: %w", err)
	}
	outbox.through.Store(max(outbox.through.Load(), p.archive.through))
	return nil
}

func (p *PrometheusStore) startBlockPublication(manualCatalog bool, interval, compactRetryDelay time.Duration) {
	outbox := p.blockPublication
	if outbox == nil {
		return
	}
	outbox.target.Store(p.sealed)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var catalogDone chan struct{}
	if outbox.catalog != nil && !manualCatalog {
		catalogDone = make(chan struct{})
		go p.runCatalogPublication(ctx, catalogDone)
	}
	var compactDone chan struct{}
	if p.archive.compact != nil {
		p.noteCompactArchive(p.archive.through)
	}
	if p.archive.compact != nil && !manualCatalog {
		compactDone = make(chan struct{})
		go p.runCompactCatalog(ctx, compactDone, compactRetryDelay)
	}
	outbox.stop = func() {
		cancel()
		<-done
		if catalogDone != nil {
			<-catalogDone
		}
		if compactDone != nil {
			<-compactDone
		}
	}
	if interval == 0 {
		interval = time.Second
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if err := p.publishCompletedSeals(ctx, outbox.target.Load()); err != nil && ctx.Err() == nil {
				zapwriter.Logger("prometheus").Warn("publish sealed Prometheus blocks", zap.Error(err))
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (p *PrometheusStore) runCatalogPublication(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := p.publishCompletedCatalog(ctx); err != nil && ctx.Err() == nil {
			zapwriter.Logger("prometheus").Warn("publish Prometheus query catalog", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *PrometheusStore) publishSeals(ctx context.Context, publisher *prompart.S3BlockPublisher, after, target uint64, committed func(uint64)) error {
	entries, err := os.ReadDir(p.parts)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		text, ok := strings.CutPrefix(entry.Name(), "seal-")
		last, err := strconv.ParseUint(text, 10, 64)
		if !ok || err != nil || !entry.IsDir() || entry.Name() != promSequence("seal", last) ||
			last <= after || last > target {
			continue
		}
		dir := filepath.Join(p.parts, entry.Name())
		if p.checkpointPrefix == "" {
			err = publisher.PublishSeal(ctx, dir, p.id, after+1, last)
		} else {
			err = publisher.PublishIntakeSeal(ctx, dir, p.id, after+1, last, p.journalLease)
		}
		if err != nil {
			return err
		}
		after = last
		if committed != nil {
			committed(last)
		}
	}
	if after != target {
		return fmt.Errorf("missing completed seal at frontier %d", target)
	}
	return nil
}

func (p *PrometheusStore) closeBlockPublication() error {
	outbox := p.blockPublication
	if outbox == nil {
		return nil
	}
	outbox.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The owner loop has stopped and already consumed the final seal result.
	if err := p.publishCompletedSeals(ctx, p.sealed); err != nil {
		return err
	}
	return p.publishCompletedCatalog(ctx)
}

func (p *PrometheusStore) publishCompletedSeals(ctx context.Context, target uint64) error {
	outbox := p.blockPublication
	if after := outbox.through.Load(); after < target {
		if err := p.publishSeals(ctx, outbox.publisher, after, target, outbox.through.Store); err != nil {
			return err
		}
	}
	if p.checkpointPrefix != "" && outbox.checkpoint.Load() < target {
		if err := p.publishIntakeCheckpoints(ctx, target); err != nil {
			return err
		}
	}
	if p.writerCache != nil {
		return p.trimWriterCache(ctx)
	}
	return nil
}

func (p *PrometheusStore) publishCompletedCatalog(ctx context.Context) error {
	outbox := p.blockPublication
	catalog := outbox.catalog
	if catalog == nil {
		return nil
	}
	target := outbox.checkpoint.Load()
	if catalog.through >= target {
		return nil
	}
	through, err := outbox.publisher.PublishCatalogSeals(ctx, catalog.prefix, p.id, target, p.journalLease)
	catalog.through = max(catalog.through, through)
	return err
}
