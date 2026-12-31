package carbon

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/storecopy"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/tcp"
)

func testStoreCopyLiveIngestionReplayAndParity(t *testing.T) {
	for _, incremental := range []bool{false, true} {
		t.Run(map[bool]string{false: "exact", true: "converted-v7"}[incremental], func(t *testing.T) {
			if isolatedLifecycleCase(t) {
				return
			}
			const schema = "[all]\npattern = .*\nretentions = 1s:1h\n"
			var path string
			var cfg *Config
			if incremental {
				path, cfg = newIncrementalAppConfig(t, schema)
				seedIncrementalOriginals(t, cfg, "first")
				cfg.Buckyd.Enabled = true
				cfg.Whisper.StoreTimeBuckets = true
				incrementalLease(t, cfg, 2, 4)
			} else {
				path, cfg = newSharedAppConfig(t, schema)
			}
			cfg.Whisper.StoreEncoding = "exact"
			cfg.Whisper.StoreSyncInterval = &Duration{time.Hour}
			cfg.Buckyd.CopyMinFreeBytes = 1
			cfg.Common.MetricInterval = &Duration{time.Hour}
			cfg.InputLog.Enabled = true
			cfg.InputLog.Path = filepath.Join(filepath.Dir(path), "input-log")
			cfg.InputLog.SyncInterval = Duration{time.Hour}
			cfg.InputLog.MaxAge = Duration{2 * time.Hour}
			cfg.InputLog.SegmentSize = 16 << 20
			cfg.Tcp.Enabled = true
			writeSharedConfig(t, path, cfg)
			source := New(path)
			if err := source.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			if err := source.Start(); err != nil {
				t.Fatal(err)
			}
			defer source.Stop()
			if incremental {
				waitMigration(t, func() bool { return source.incrementalMigration.Load().receipt()["phase"] == "shared" })
			}
			now := time.Now().Unix()
			const metrics, rounds = 12, 5
			ctx := t.Context()
			for i := range metrics {
				if incremental {
					source.Cache.Add(points.OnePoint(fmt.Sprintf("copy.%d", i), float64(i), now-180))
					continue
				}
				name := fmt.Sprintf("copy.%d", i)
				if _, err := source.MetricStore.Create(ctx, store.MetricConfig{
					Name: name, AggregationMethod: store.Average, Retentions: []store.Retention{{Step: 1, Count: 3600}},
				}); err != nil {
					t.Fatal(err)
				}
				if err := source.MetricStore.UpdateMany(ctx, name, []store.Point{{Timestamp: now - 180, Value: float64(i)}}); err != nil {
					t.Fatal(err)
				}
			}
			if incremental {
				waitCopy(t, source.Cache.IsEmpty)
				for i := range metrics {
					snap, err := source.MetricStore.Snapshot(ctx, fmt.Sprintf("copy.%d", i))
					if err != nil || len(snap.Archives[0].Points) != 1 {
						t.Fatalf("baseline metric %d was not persisted: %v", i, err)
					}
				}
			}
			if err := source.MetricStore.Flush(); err != nil {
				t.Fatal(err)
			}
			ranges := make(chan struct{})
			continueCopy := make(chan struct{})
			var once sync.Once
			handler := source.Buckyd.Handler()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == storecopy.Endpoint+"/file" {
					once.Do(func() { close(ranges); <-continueCopy })
				}
				handler.ServeHTTP(w, r)
			}))
			defer server.Close()
			resumeCopy := sync.OnceFunc(func() { close(continueCopy) })
			defer resumeCopy()
			client := &storecopy.Client{URL: server.URL}
			manifest, err := client.Manifest(ctx, "begin", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := source.ReloadConfig(); err == nil {
				t.Fatal("reload allowed during copy")
			}
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(root, "clone")
			options := storecopy.PullOptions{Workers: 4, Chunk: 1 << 20, Apply: true}
			copied := make(chan error, 1)
			copyCtx, cancelCopy := context.WithTimeout(ctx, 10*time.Second)
			defer cancelCopy()
			go func() { copied <- client.Pull(copyCtx, destination, manifest.ID, options) }()
			select {
			case <-ranges:
			case err := <-copied:
				t.Fatalf("copy exited before requesting files: %v", err)
			case <-copyCtx.Done():
				t.Fatal(copyCtx.Err())
			}
			addr := source.Receivers[0].Receiver.(*tcp.TCP).Addr().(*net.TCPAddr)
			conn, err := net.DialTCP("tcp", nil, addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			// Exercise several sender flushes with the same small set of points.
			writer := bufio.NewWriterSize(conn, 512)
			for round := range rounds {
				for i := range metrics + 1 {
					if _, err := fmt.Fprintf(writer, "copy.%d %d %d\n", i, round*100+i, now-100+int64(round)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := writer.Flush(); err != nil {
				t.Fatal(err)
			}
			// The unbuffered receiver closes after handing its final points
			// to the cache. Commit once while the copy still holds the pin.
			if err := conn.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, conn); err != nil {
				t.Fatal(err)
			}
			log := source.inputLog.Load()
			if err := log.Sync(); err != nil {
				t.Fatal(err)
			}
			baselineLogged := int64(0)
			if incremental {
				baselineLogged = metrics
			}
			if got, want := log.Metrics().PointsWritten, (metrics+1)*rounds+baselineLogged; got < want {
				t.Fatalf("journal wrote %d points during copy, want at least %d", got, want)
			}
			resumeCopy()
			if err := <-copied; err != nil {
				t.Fatal(err)
			}
			if err := checkStoreConversion(filepath.Join(destination, "store")); err == nil {
				t.Fatal("partial copy was allowed to serve")
			}
			manifest, err = client.Manifest(ctx, "seal", manifest.ID)
			if err != nil || !manifest.Sealed {
				t.Fatal(manifest, err)
			}
			if len(source.Receivers) != 0 {
				t.Fatal("source receivers were not fenced")
			}
			options.ReuseVerified = true
			if err := client.Pull(ctx, destination, manifest.ID, options); err != nil {
				t.Fatal(err)
			}
			if err := storecopy.Prepare(destination, incremental); err != nil {
				t.Fatal("prepare:", err)
			}

			clonePath, cloneCfg := newSharedAppConfig(t, schema)
			cloneCfg.Whisper.StoreEncoding = "exact"
			cloneCfg.Whisper.StoreDir = filepath.Join(destination, "store")
			cloneCfg.InputLog = cfg.InputLog
			cloneCfg.InputLog.Path = filepath.Join(destination, "input-log")
			cloneCfg.Common.MetricInterval = &Duration{time.Hour}
			if incremental {
				cloneCfg.Whisper.StoreIncrementalMigration = true
				cloneCfg.Whisper.StoreTimeBuckets = true
				cloneCfg.Whisper.FLock = true
				cloneCfg.Whisper.Compressed = true
				cloneCfg.Whisper.DataDir = filepath.Join(destination, "empty-originals")
				cloneCfg.Carbonserver.TrieIndex = true
				cloneCfg.Carbonserver.TrigramIndex = false
				cloneCfg.Carbonserver.ConcurrentIndex = true
				cloneCfg.Carbonserver.RealtimeIndex = 100
				cloneCfg.Carbonserver.FileListCache = filepath.Join(destination, "rebuilt.flc")
				cloneCfg.Carbonserver.FileListCacheVersion = 2
			}
			writeSharedConfig(t, clonePath, cloneCfg)
			clone := New(clonePath)
			if err := clone.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			if err := clone.Start(); err != nil {
				t.Fatal(err)
			}
			defer clone.Stop()
			waitCopy(t, clone.Cache.IsEmpty)
			for i := range metrics + 1 {
				snap, err := clone.MetricStore.Snapshot(ctx, fmt.Sprintf("copy.%d", i))
				if err != nil {
					t.Fatal(err)
				}
				expected := rounds
				if i < metrics {
					expected++
				}
				if len(snap.Archives[0].Points) != expected {
					t.Fatalf("copy.%d has %d points, want %d", i, len(snap.Archives[0].Points), expected)
				}
				got := map[int64]float64{}
				for _, point := range snap.Archives[0].Points {
					got[point.Timestamp] = point.Value
				}
				if i < metrics {
					if value, ok := got[now-180]; !ok || value != float64(i) {
						t.Fatal("baseline missing", i)
					}
				}
				for round := range rounds {
					value, ok := got[now-100+int64(round)]
					if !ok || value != float64(round*100+i) {
						t.Fatal("live point missing", i, round, got)
					}
				}
			}
			stats := clone.inputLog.Load().Metrics()
			if stats.ReplayedPoints < (metrics+1)*rounds {
				data, _ := json.Marshal(stats)
				t.Fatal("wrong replay count", string(data))
			}
			if _, err := client.Manifest(ctx, "release", manifest.ID); err != nil {
				t.Fatal(err)
			}
			if paths, err := filepath.Glob(filepath.Join(cfg.Whisper.StoreDir, ".store-copy-*")); err != nil || len(paths) != 0 {
				t.Fatal("source checkpoint was not cleaned", paths, err)
			}
			clone.Stop()
			restarted := New(clonePath)
			if err := restarted.ParseConfig(); err != nil {
				t.Fatal(err)
			}
			if err := restarted.Start(); err != nil {
				t.Fatal(err)
			}
			defer restarted.Stop()
			waitCopy(t, func() bool {
				snap, err := restarted.MetricStore.Snapshot(ctx, fmt.Sprintf("copy.%d", metrics))
				return err == nil && len(snap.Archives[0].Points) == rounds
			})
			t.Logf("copied %d baseline metrics and replayed %d live points with zero missing", metrics, stats.ReplayedPoints)
		})
	}
}

func waitCopy(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !check() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("copy condition timed out")
		}
	}
}
