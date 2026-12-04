package carbon

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/handoff"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/tcp"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

// Take the input-only offer before ANY cache-sized startup work. This uses the
// existing protocol, including when upgrading from a predecessor that does not
// know about startup capture. Mirrored read handoff retains its existing path.
func (app *App) startStartupInput() error {
	if app.Config.InputLog.StartupAppend {
		if err := app.tryStartupInput(); err != nil {
			return err
		}
		if app.startupInput == nil {
			return errors.New("startup input log requires compatible recovery state and sufficient headroom")
		}
		return nil
	}
	resume, err := readStartupResume(app.Config.Dump.Path)
	if err != nil {
		return err
	}

	fences, err := filepath.Glob(filepath.Join(app.Config.Dump.Path, "input.*.tail.bin.capture-epoch-*"+startupDirectSuffix))
	if err != nil {
		return err
	}
	if len(fences) > 0 && !app.Config.InputLog.Enabled {
		return errors.New("retained direct capture requires its input log; preserve recovery sources and reenable input logging")
	}
	if err := app.tryStartupInput(); err != nil {
		return err
	}
	if (len(fences) > 0 || resume != nil) && app.startupInput == nil {
		return errors.New("retained direct capture requires ordered startup recovery; preserve sources and restore compatible configuration, manifest and headroom")
	}
	return nil
}

func (app *App) tryStartupInput() error {
	if app.startupInput != nil {
		return nil
	}
	c := app.Config
	resume, resumeErr := readStartupResume(c.Dump.Path)
	if c.InputLog.StartupAppend && legacyStartupPresent(c.Dump.Path) {
		resume, resumeErr = nil, nil
	}
	if resumeErr != nil {
		return resumeErr
	}
	if !c.Dump.StoreInputHandoff || !c.Dump.Enabled ||
		c.Whisper.StorageBackend != "pebble-chunk" || c.Whisper.StoreMirrorFiles ||
		(c.Tags.Enabled && !c.InputLog.StartupAppend) || !c.Tcp.Enabled || c.Tcp.BufferSize != 0 || c.Tcp.Compression != "" ||
		c.Udp.Enabled || c.Pickle.Enabled || len(c.Receiver) != 0 {
		return nil
	}
	// Only the name is needed here; full checksum/root/index validation remains
	// on the ordinary startup path, before a point can enter the cache.
	f, err := os.Open(filepath.Join(c.Dump.Path, recovery.ManifestName))
	var manifest recovery.Manifest
	missingCheckpoint := errors.Is(err, os.ErrNotExist)
	if !missingCheckpoint {
		if err != nil {
			return nil
		}
		err = json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&manifest)
		_ = f.Close()
		if err != nil || filepath.Base(manifest.WAL.Name) != manifest.WAL.Name || manifest.WAL.Name == "." {
			return nil
		}
		// A previously retired checkpoint can leave its manifest behind.
		// Only a fully absent pair can use journal-only recovery. A partial
		// checkpoint retains the ordinary validation/recovery path.
		if manifest.Cache.Name != "" && filepath.Base(manifest.Cache.Name) == manifest.Cache.Name {
			_, cacheErr := os.Stat(filepath.Join(c.Dump.Path, manifest.Cache.Name))
			_, walErr := os.Stat(filepath.Join(c.Dump.Path, manifest.WAL.Name))
			missingCheckpoint = errors.Is(cacheErr, os.ErrNotExist) && errors.Is(walErr, os.ErrNotExist)
		}
	}
	entries, scanErr := os.ReadDir(c.Dump.Path)
	if missingCheckpoint && manifest.WAL.Name != "" {
		// Retiring the checkpoint pair does not retire its input generation.
		// Retained tails/direct fences and a live handoff still use this WAL's
		// namespace to preserve the history/capture/journal ordering boundary.
		if app.handoffClaim != nil {
			missingCheckpoint = false
		}
		for _, entry := range entries {
			if !entry.IsDir() && recovery.IsGenerationTail(entry.Name(), manifest.WAL.Name) {
				missingCheckpoint = false
				break
			}
		}
	}
	if resume != nil {
		manifest.WAL.Name = strings.TrimSuffix(resume.Root, ".tail.bin") + ".bin"
		missingCheckpoint = false
	}
	journalOnly := resume != nil
	if missingCheckpoint && c.InputLog.Enabled && app.handoffClaim == nil {
		logs, _ := filepath.Glob(filepath.Join(c.InputLog.Path, "*.log"))
		tails, _ := filepath.Glob(filepath.Join(c.Dump.Path, "input.journal-recovery.tail.bin*"))
		journalOnly = len(logs) > 0 || len(tails) > 0
	}
	if journalOnly && resume == nil {
		// Reuse a stable capture namespace without manufacturing or changing
		// a checkpoint. Ordinary journal validation remains authoritative.
		manifest = recovery.Manifest{}
		manifest.WAL.Name = "input.journal-recovery.bin"
	} else if missingCheckpoint && !c.InputLog.StartupAppend {
		return nil
	}
	if scanErr != nil {
		return scanErr
	}

	_, err = filepath.Glob(filepath.Join(c.Dump.Path, recovery.TailName(manifest.WAL.Name)+".capture-*.tail.bin"))
	if err != nil {
		return err
	}
	orphanedCapture := false
	for _, entry := range entries {
		name := entry.Name()
		generation := strings.HasPrefix(name, "cache.") || strings.HasPrefix(name, recovery.CompactPrefix) || strings.HasPrefix(name, recovery.BlocksPrefix) || strings.HasPrefix(name, "input.") || strings.HasPrefix(name, recovery.CompactInputPrefix)
		if !c.InputLog.StartupAppend && resume == nil && generation && name != manifest.Cache.Name && name != manifest.WAL.Name && !recovery.IsGenerationTail(name, manifest.WAL.Name) {
			zapwriter.Logger("app").Error("startup capture requires a single ordered recovery generation; using ordinary recovery", zap.String("filename", name))
			return nil
		}
		if !orphanedCapture && app.handoffClaim == nil && !entry.IsDir() && recovery.IsGenerationTail(name, manifest.WAL.Name) && recovery.IsCaptureSegment(name) && !handoff.Locked(filepath.Join(c.Dump.Path, name)) {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			orphanedCapture = info.Size() > 0 || isStartupDirectFence(name)
		}
	}
	if app.handoffClaim == nil && !orphanedCapture && !journalOnly && !c.InputLog.StartupAppend {
		return nil
	}
	policy := startupPolicy(filepath.Join(c.Dump.Path, recovery.TailName(manifest.WAL.Name)))
	if c.InputLog.StartupAppend {
		policy.shards = 0
	}
	policy.log()
	if policy.available < 64<<20 || policy.spoolBytes < 64<<20 {
		state := &startupInput{policy: policy, sealed: make(chan struct{})}
		close(state.sealed)
		state.fallback.Store(true)
		app.startupCaptureState.Store(state)
		zapwriter.Logger("app").Error("startup capture lacks safe headroom; using ordered input recovery", zap.Int64("available_memory_bytes", policy.available), zap.Int64("spool_limit_bytes", policy.spoolBytes))
		return nil
	}
	claim := app.handoffClaim
	app.handoffClaim = nil
	var h *tcp.Handoff
	tcpOptions := c.Tcp
	if claim == nil {
		// A crashed capture owner has no sockets to transfer. Start a new
		// capture receiver so its retained epochs use the same parallel,
		// ordered replay path as a normal handoff.
		h, tcpOptions, err = listenStartupCapture(c.Tcp)
		if err != nil {
			return err
		}
	} else {
		ln, _, err := claim.Take(&net.TCPAddr{})
		if ln != nil {
			_ = ln.Close()
			_ = claim.Close()
			return errors.New("expected an input-only store handoff")
		}
		if err != nil {
			_ = claim.Close()
			return fmt.Errorf("take early input offer: %w", err)
		}
		in, err := claim.TakeInput()
		if err != nil {
			return fmt.Errorf("take early store input: %w", err)
		}
		if in == nil {
			return nil
		}
		defer in.Close()
		h = takeInputReceiver(in, "tcp")
		if h == nil {
			return errors.New("store input handoff has no TCP receiver")
		}
	}
	// The predecessor can still own the journal until its socket transfer is
	// committed. Take disk ownership after TakeInput, before any receiver starts
	// acknowledging new input or any cache/storage allocation begins.
	if c.InputLog.StartupAppend {
		discarded, err := app.discardLegacyStartup()
		if err != nil {
			closeTCPHandoff(h)
			return err
		}
		if discarded {
			resume = nil
		}
	}
	if err := app.ownInputLog(); err != nil {
		closeTCPHandoff(h)
		return err
	}
	if manifest.WAL.Name == "" {
		manifest.WAL.Name = "input.journal-recovery.bin"
	}
	spool, err := openStartupInputWithPolicy(filepath.Join(c.Dump.Path, recovery.TailName(manifest.WAL.Name)), policy)
	if err != nil {
		closeTCPHandoff(h)
		return err
	}
	spool.resume = resume
	if c.InputLog.StartupAppend {
		log := app.inputLog.Load()
		log.StartAppend()
		spool.journal = newStartupJournal(spool, log, c.InputLog.Path, c.Tags.Enabled)
	}
	if receiverStoreHook != nil {
		spool.observe, _ = receiverStoreHook(func(*points.Points) {}, func([]byte, float64, int64) {})
	}
	r, err := tcp.NewInheritedCapture("tcp", tcpOptions, h, spool)
	if err != nil {
		_ = spool.close()
		return err
	}
	spool.journalOnly = journalOnly
	spool.receiver = r
	spool.startMonitor(spool.policy.spoolBytes)
	app.startupCaptureState.Store(spool)
	app.startupInput = spool
	app.Receivers = []*NamedReceiver{{Name: "tcp", Receiver: r}}
	app.restart.noteInputOpened()
	zapwriter.Logger("app").Info("input capture active before storage and checkpoint", zap.String("filename", spool.path), zap.Int("connections", len(h.Conns)))
	return nil
}

func listenStartupCapture(options *tcp.Options) (*tcp.Handoff, *tcp.Options, error) {
	addr, err := net.ResolveTCPAddr("tcp", options.Listen)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	bound := *options
	bound.Listen = listener.Addr().String()
	file, err := listener.File()
	_ = listener.Close()
	if err != nil {
		return nil, nil, err
	}
	return &tcp.Handoff{Listener: file}, &bound, nil
}

// Attach replay without replacing or detaching any receiver. Startup returns
// while constrained partitions keep accepting durable input in the background.
func (app *App) finishStartupInput(core *cache.Cache) {
	s := app.startupInput
	if s == nil {
		return
	}
	sink := &startupSink{groupedAdd: core.AddRecoveryMetric, admission: core, add: core.AddRecoveredFrom, liveAdd: core.AddCapturedFrom, canRetire: func() bool { return !core.HasPendingRecovery() }, syncHistory: app.syncInputLog}
	if app.MetricStore != nil {
		sink.syncStore = app.MetricStore.Sync
	}
	add, addPoint := core.Add, core.AddPoint
	if receiverStoreHook != nil {
		add, addPoint = receiverStoreHook(add, addPoint)
	}
	sink.directAdd = add
	sink.drain = core.SetRecoveryDrain
	// Persist startup sources without waiting for steady-state batch deadlines.
	core.SetRecoveryDrain(true)
	if s.receiver != nil {
		s.receiver.SetPointOut(addPoint)
		if receiverStoreHook == nil {
			s.receiver.SetPointsOut(core.AddPoints)
			s.receiver.SetPointBatchOut(core.AddPointBatch)
			s.receiver.SetStreamPointOut(core.AddStreamPoint)
			s.receiver.SetStreamPointsOut(core.AddStreamPoints)
			s.receiver.SetStreamNameResolver(core.ResolveStreamName)
		}
	}
	if log := app.inputLog.Load(); log != nil && app.Config.InputLog.Enabled && s.journal == nil {
		sink.startLog = func() (func() error, error) {
			log := app.inputLog.Load()
			if log == nil {
				return nil, errors.New("input log unavailable after reset failure")
			}
			// Do not retire files belonging to an active store-copy session.
			if _, err := log.PinCopy(); err != nil {
				return nil, err
			}
			stats := log.Metrics()
			if stats.PointsWritten == 0 && stats.ReplayedPoints == 0 && (s.resume == nil || s.journalReset) {
				// The usual handoff has a fresh journal. Its first records are
				// the new direct suffix, so checkpoint/tail sources can remain
				// pending and retire behind this retention pin.
				return log.ReleaseCopy, nil
			}
			if s.legacy.first.Load() != nil || !core.InputLogIdle() {
				_ = log.ReleaseCopy()
				// These finite older sources gate a new journal boundary. At
				// low input, metrics/max-delay would only decay toward zero.
				core.SetRecoveryDrain(true)
				return nil, errors.New("earlier journal/history sources have not persisted")
			}
			if sink.syncStore != nil {
				if err := sink.syncStore(); err != nil {
					_ = log.ReleaseCopy()
					return nil, err
				}
			}
			// Input is still fenced into capture. Old journal values have all
			// persisted; discard their replay eligibility before placing a new
			// epoch boundary, including the truncate-lag grace period.
			app.inputLog.Store(nil)
			if err := log.Retire(); err != nil {
				return nil, err
			}
			core.DisableInputLog()
			core.EnableInputLogFromNow()
			s.journalReset = true
			if err := app.openInputLog(core); err != nil {
				return nil, err
			}
			log = app.inputLog.Load()
			_, err := log.PinCopy()
			return log.ReleaseCopy, err
		}
	}
	logPath, draining := app.Config.InputLog.Path, app.Persister != nil
	s.startReplay(sink, func() error {
		// Older epochs precede the current stream, including after a crash during
		// partially completed startup. Current files stay exclusively locked.
		entries, err := os.ReadDir(filepath.Dir(s.path))
		if err != nil {
			return err
		}
		paths := []string{s.path}
		currentEpoch := fmt.Sprintf("%s.capture-epoch-%020d.", s.path, s.epoch)
		for _, entry := range entries {
			path := filepath.Join(filepath.Dir(s.path), entry.Name())
			// Only this owner's epoch is live capture. A predecessor may still
			// be releasing older files: include them and wait in openSegment,
			// rather than silently declaring history complete without them.
			if path != s.path && !entry.IsDir() && recovery.IsTail(entry.Name()) && !strings.HasPrefix(path, currentEpoch) {
				paths = append(paths, path)
			}
		}
		// Inventory once, before any history applies. Scrapes and replay never
		// rescan the directory. Refresh sizes after acquiring predecessor locks.
		sizes := make(map[string]int64, len(paths))
		var historyBytes, historySegments int64
		for _, path := range paths {
			info, e := os.Stat(path)
			if e != nil {
				return e
			}
			sizes[path] = info.Size()
			historyBytes += info.Size()
			if info.Size() > 0 {
				historySegments++
			}
		}
		s.historyPendingBytes.Store(historyBytes)
		s.historyPendingSegments.Store(historySegments)
		slices.Sort(paths)
		fencedEpoch := ""
		for _, path := range paths {
			if isStartupDirectFence(path) {
				fencedEpoch = strings.TrimSuffix(path, startupDirectSuffix)
			}
		}
		cancelled := func() bool {
			select {
			case <-s.replayStop:
				return true
			case <-s.stop:
				return true
			default:
				return false
			}
		}
		tail := s.legacy.current.Load()
		if tail.source == nil {
			tail.source = s.legacy.stream.NextCaptured()
		}
		add := func(source *cache.RecoverySource) func(*points.Points) {
			return func(p *points.Points) {
				for !core.HasRecoveryCapacityFor(p.Metric, len(p.Data)) {
					if cancelled() {
						return
					}
					time.Sleep(time.Millisecond)
				}
				if !cancelled() {
					core.AddRecoveredFrom(p, source)
				}
			}
		}
		replayLog := func() error {
			if s.journal != nil {
				return nil
			}
			if s.historyLog.Load() != nil {
				return nil
			}
			seg := &startupSegment{source: s.legacy.stream.NextJournal()}
			s.appendHistory(tail, seg)
			tail = seg
			s.historyLog.Store(seg)
			// The journal may have been retired and replaced since this cursor
			// committed. Its per-segment salts decide which prefixes still match.
			err := app.replayInputLogWith(core, s.replayStop, logPath, draining, seg.source)
			if err == nil {
				seg.sealed.Store(true)
				seg.replayed.Store(true)
			}
			return err
		}
		openSegment := func(path string) (*startupSegment, error) {
			if path == s.path {
				seg := s.legacy.current.Load()
				if seg.source == nil {
					seg.source = s.legacy.stream.NextCaptured()
				}
				return seg, nil
			}
			f, e := os.OpenFile(path, os.O_RDWR, 0600)
			if e != nil {
				return nil, e
			}
			started := time.Now()
			unlock, e := handoff.LockExclusive(path)
			if e != nil {
				f.Close()
				return nil, e
			}
			info, e := f.Stat()
			if e != nil {
				f.Close()
				unlock()
				return nil, e
			}
			seg := &startupSegment{file: f, path: path, unlock: unlock, source: s.legacy.stream.NextCaptured()}
			zapwriter.Logger("app").Info("historical input tail opened", zap.String("filename", path), zap.Duration("lock_wait", time.Since(started)))
			seg.size.Store(info.Size())
			s.historyPendingBytes.Add(info.Size() - sizes[path])
			if sizes[path] == 0 && info.Size() > 0 {
				s.historyPendingSegments.Add(1)
			}
			if sizes[path] > 0 && info.Size() == 0 {
				s.historyPendingSegments.Add(-1)
			}
			s.size.Add(info.Size())
			s.appendHistory(tail, seg)
			tail = seg
			return seg, nil
		}
		replaySegment := func(seg *startupSegment, framed bool) error {
			offset := int64(0)
			if s.resume != nil {
				offset = s.resume.Offsets[filepath.Base(seg.path)]
			}
			// The stable raw-tail name is recreated empty when its previous
			// incarnation was durably released. Its snapshot/store authority
			// remains valid; the old byte cursor belongs to the removed file.
			if seg.path == s.path && seg.size.Load() == 0 {
				offset = 0
			}
			if offset < 0 || offset > seg.size.Load() {
				return fmt.Errorf("invalid startup replay cursor for %s", seg.path)
			}
			seg.offset.Store(offset)
			section := io.NewSectionReader(seg.file, offset, seg.size.Load()-offset)
			reader := startupStoppedReader{reader: section, stop: s.replayStop}
			var applied int64
			advance := func(end int64) {
				s.historyPendingBytes.Add(applied - end)
				applied = end
				seg.offset.Store(end)
			}
			advance(offset)
			started := time.Now()
			var loaded int
			var e error
			if framed && inputlog.IsSegment(seg.file) {
				loaded, e = s.replayInputSegment(seg, sink, offset, func(end int64, n int) { s.historyPoints.Add(int64(n)); advance(end) })
			} else if framed {
				loaded, e = s.replayCaptureBatches(reader, seg.source, sink, func(end int64, n int) {
					s.historyPoints.Add(int64(n))
					advance(offset + end)
				})
			} else {
				// Keep the reader's consumed record frontier separate from read-ahead.
				buffer := bufio.NewReaderSize(reader, 1<<20)
				apply := add(seg.source)
				e = points.ReadBinary(buffer, func(p *points.Points) {
					apply(p)
					if !cancelled() {
						loaded += len(p.Data)
						pos, _ := section.Seek(0, io.SeekCurrent)
						advance(offset + pos - int64(buffer.Buffered()))
					}
				})
			}
			if e != nil && !errors.Is(e, io.EOF) && !errors.Is(e, io.ErrUnexpectedEOF) {
				return e
			}
			if cancelled() {
				return errStartupReplayStopped
			}
			advance(seg.size.Load())
			if seg.size.Load() > 0 {
				s.historyPendingSegments.Add(-1)
			}
			if seg.path == s.path {
				s.legacy.offset.Store(seg.size.Load())
			}
			seg.sealed.Store(true)
			seg.replayed.Store(true)
			zapwriter.Logger("app").Info("input tail loaded", zap.String("filename", seg.path), zap.Int("points", loaded), zap.Duration("runtime", time.Since(started)), zap.Bool("input_capturing", true))
			return nil
		}
		if s.resume != nil {
			for _, name := range s.resume.Snapshots {
				path := filepath.Join(filepath.Dir(s.path), name)
				if _, e := os.Stat(path); errors.Is(e, os.ErrNotExist) {
					continue
				} else if e != nil {
					return e
				}
				seg, e := openSegment(path)
				if e != nil {
					return e
				}
				if e = replaySegment(seg, false); e != nil {
					return e
				}
			}
		}
		for i := 0; i < len(paths); {
			if cancelled() {
				return errStartupReplayStopped
			}
			if !recovery.IsCaptureSegment(filepath.Base(paths[i])) {
				seg, e := openSegment(paths[i])
				if e != nil {
					return e
				}
				if e = replaySegment(seg, false); e != nil {
					return e
				}
				i++
				continue
			}
			if fencedEpoch == "" {
				if e := replayLog(); e != nil {
					return e
				}
			}
			// Epoch first, partition second, segment sequence last. Readers
			// overlap partitions only, joining before the next epoch begins.
			epochKey := func(path string) string {
				prefix, suffix, _ := strings.Cut(path, ".capture-epoch-")
				epoch, _, _ := strings.Cut(suffix, ".")
				return prefix + ".capture-epoch-" + epoch
			}
			epoch := epochKey(paths[i])
			groups := make(map[string][]*startupSegment)
			for i < len(paths) && recovery.IsCaptureSegment(filepath.Base(paths[i])) && epochKey(paths[i]) == epoch {
				seg, e := openSegment(paths[i])
				if e != nil {
					return e
				}
				_, suffix, _ := strings.Cut(paths[i], ".capture-epoch-")
				fields := strings.Split(suffix, ".")
				groups[fields[1]] = append(groups[fields[1]], seg)
				i++
			}
			jobs := make(chan []*startupSegment, len(groups))
			for _, segments := range groups {
				jobs <- segments
			}
			close(jobs)
			failures := make(chan error, len(groups))
			var wg sync.WaitGroup
			// Capture appenders and socket readers need runnable capacity while
			// old epochs are backlogged. Queue feedback handles transient bursts.
			for range min(len(groups), max(1, runtime.GOMAXPROCS(0)/2)) {
				wg.Go(func() {
					for segments := range jobs {
						for _, seg := range segments {
							if e := replaySegment(seg, true); e != nil {
								failures <- e
								break
							}
						}
					}
				})
			}
			wg.Wait()
			close(failures)
			for e := range failures {
				return e
			}
			if epoch == fencedEpoch {
				if e := replayLog(); e != nil {
					return e
				}
			}
		}

		if cancelled() {
			return errStartupReplayStopped
		}
		return replayLog()

	})
	zapwriter.Logger("app").Info("startup input replay running without pausing receivers", zap.Int("partitions", len(s.shards)))
}

func closeTCPHandoff(h *tcp.Handoff) {
	_ = h.Listener.Close()
	for _, conn := range h.Conns {
		handoff.CloseInputConn(conn.File, len(conn.Leftover), zapwriter.Logger("app"), "inherited_start_failed")
	}
}

var errStartupReplayStopped = errors.New("startup input replay stopped")

type startupStoppedReader struct {
	reader io.Reader
	stop   <-chan struct{}
}

func (r startupStoppedReader) Read(p []byte) (int, error) {
	select {
	case <-r.stop:
		return 0, errStartupReplayStopped
	default:
		return r.reader.Read(p)
	}
}
