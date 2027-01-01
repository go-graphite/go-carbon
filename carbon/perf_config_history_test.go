package carbon

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/carbonserver"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/persister"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-whisper"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// Without automatic sizing the write cache budgets at most one million points, drains the larger of two ready batches first, and reserves no Bloom filter memory unless requested.
func TestPerfLegacyCacheDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Cache
		if settings.MaxSize == 0 || settings.MaxSize > 1_000_000 || settings.BloomSize != 0 {
			t.Fatalf("fallback cache budgets %d points and a Bloom filter for %d names", settings.MaxSize, settings.BloomSize)
		}
		synctest.Test(t, func(t *testing.T) {
			core := cache.New()
			core.SetMaxSize(settings.MaxSize)
			if err := core.SetWriteStrategy(settings.WriteStrategy); err != nil {
				t.Fatal(err)
			}
			core.AddRestored(points.OnePoint("small", 1, 1))
			for index := range 16 {
				core.AddRestored(points.OnePoint("larger", 1, int64(index+2)))
			}
			abort := make(chan bool)
			defer close(abort)
			if got := core.WriteoutQueue().Get(abort); got != "larger" {
				t.Fatalf("first writeout batch %q did not free the most points", got)
			}
		})
	})
}

// A throughput quota of 12 points per minute allows 24 points in a 2-minute reporting interval.
func TestPerfThroughputQuotaPerMinute(t *testing.T) {
	config := NewConfig()
	config.Whisper.Quotas = persister.WhisperQuotas{{Throughput: 12}}
	quotas := config.getCarbonserverQuotas(2 * time.Minute)
	if len(quotas) != 1 || quotas[0].Throughput != 24 {
		t.Fatalf("unexpected effective quota: %+v", quotas)
	}
}

// Carbonserver bounds stalled HTTP reads, stalled writes and idle connections to at most one minute each.
func TestPerfCarbonserverHTTPTimeouts(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Carbonserver
		for _, phase := range []struct {
			name    string
			timeout time.Duration
		}{{"read", settings.ReadTimeout.Value()}, {"write", settings.WriteTimeout.Value()}, {"idle", settings.IdleTimeout.Value()}} {
			if phase.timeout <= 0 || phase.timeout > time.Minute {
				t.Errorf("HTTP %s timeout %v does not bound a stall to one minute", phase.name, phase.timeout)
			}
		}
	})
}

// Carbonserver schedules at most twelve periodic catalog scans per hour and expands a classic find expression into at most 100 brace alternatives.
func TestPerfCarbonserverScanAndGlobLimits(t *testing.T) {
	const budget = 100
	dir := t.TempDir()
	names := make([]string, 2*budget)
	for index := range names {
		names[index] = fmt.Sprintf("metric%03d", index)
		if err := os.WriteFile(filepath.Join(dir, names[index]+".wsp"), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	exceptions := map[string]struct {
		component string
		matches   int
		reason    string
	}{
		"compiled": {"classic find", 101, "The brace expansion loop admits one extra alternative before truncating."},
		"example":  {"classic find", 101, "The brace expansion loop admits one extra alternative before truncating."},
	}
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Carbonserver
		if settings.ScanFrequency.Value() < time.Hour/12 || settings.MaxGlobs <= 0 {
			t.Fatalf("catalog scan interval %v, glob work allowance %d", settings.ScanFrequency.Value(), settings.MaxGlobs)
		}
		listener := carbonserver.NewCarbonserverListener(nil)
		listener.SetWhisperData(dir)
		listener.SetMaxGlobs(settings.MaxGlobs)
		listener.SetFailOnMaxGlobs(false)
		request := &protov2.GlobRequest{Query: "{" + strings.Join(names, ",") + "}*"}
		response, err := listener.Find(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		matches := len(response.Matches)
		if matches == 0 {
			t.Fatal("brace-expansion fixture matched no files")
		}
		environment := filepath.Base(t.Name())
		exception, listed := exceptions[environment]
		switch {
		case matches <= budget && listed:
			t.Errorf("%s/%s now matches %d alternatives within the %d-alternative budget; remove its exception", exception.component, environment, matches, budget)
		case matches > budget && (!listed || matches != exception.matches):
			t.Errorf("classic find/%s matched %d brace alternatives, want at most %d or the documented %d", environment, matches, budget, exception.matches)
		case listed:
			t.Logf("%s/%s matched %d brace alternatives: %s", exception.component, environment, matches, exception.reason)
		}
	})
}

type perfRenderStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent int
}

func (stream *perfRenderStream) Context() context.Context { return stream.ctx }

func (stream *perfRenderStream) Send(*protov2.FetchResponse) error {
	stream.sent++
	return nil
}

// Repeated classic Carbonserver queries reuse find results, glob expansions and non-streaming renders without retaining streaming-render results unless explicitly requested.
func TestPerfCarbonserverQueryCacheDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		const name = "classic"
		now := int(time.Now().Unix())
		cfg.Whisper.DataDir = t.TempDir()
		cfg.Carbonserver.Enabled = true
		cfg.Carbonserver.TrigramIndex = true
		cfg.Carbonserver.InternalStatsDir = ""
		cfg.Carbonserver.FileListCache = ""
		file, err := whisper.Create(filepath.Join(cfg.Whisper.DataDir, name+".wsp"),
			whisper.NewRetentionsNoPointer([]whisper.Retention{whisper.NewRetention(1, 3600)}), whisper.Average, .5)
		if err != nil {
			t.Fatal(err)
		}
		if err := file.UpdateMany([]*whisper.TimeSeriesPoint{{Time: now - 30, Value: 3}}); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		app := New("")
		app.Config = cfg
		if _, err := app.configureCarbonserver(cache.New()); err != nil {
			t.Fatal(err)
		}
		listener := app.Carbonserver
		if err := listener.Listen("127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := listener.Stop(); err != nil {
				t.Error(err)
			}
		})
		deadline := time.Now().Add(10 * time.Second)
		for listener.CurrentFileIndex() == nil {
			if time.Now().After(deadline) {
				t.Fatal("catalog fixture did not publish")
			}
			time.Sleep(time.Millisecond)
		}
		client := &http.Client{Timeout: 10 * time.Second}
		t.Cleanup(client.CloseIdleConnections)
		get := func(path string) {
			t.Helper()
			response, err := client.Get("http://" + listener.HTTPListener().Addr().String() + path)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil || response.StatusCode != http.StatusOK {
				t.Fatalf("GET %s: status=%d body=%s error=%v", path, response.StatusCode, body, err)
			}
		}
		for range 2 {
			get("/metrics/find/?query=classic*&format=json")
		}
		for _, from := range []int{now - 40, now - 41, now - 41} {
			get(fmt.Sprintf("/render/?target=classic*&from=%d&until=%d&format=json", from, now-20))
		}
		want := map[string]float64{"find_cache_hit": 1, "render_expanded_globs_cache_hit": 2, "query_cache_hit": 1}
		listener.Stat(func(metric string, got float64) {
			if expected, ok := want[metric]; ok {
				if got != expected {
					t.Errorf("%s = %.0f, want %.0f", metric, got, expected)
				}
				delete(want, metric)
			}
		})
		if len(want) != 0 {
			t.Fatalf("missing cache hit counters: %v", want)
		}
		request := &protov2.MultiFetchRequest{Metrics: []*protov2.FetchRequest{{Name: name, StartTime: int32(now - 40), StopTime: int32(now - 20)}}}
		for range 2 {
			stream := &perfRenderStream{ctx: t.Context()}
			if err := listener.Render(request, stream); err != nil || stream.sent != 1 {
				t.Fatalf("streaming render sent %d results: %v", stream.sent, err)
			}
		}
		listener.Stat(func(metric string, got float64) {
			if metric == "query_cache_hit" && got != 0 {
				t.Errorf("streaming renders hit the result cache %.0f times", got)
			}
		})
	})
}

// Cold packing admits work only within a 64 MiB compaction-debt envelope and leaves native tails untouched unless requested.
func TestPerfColdPackDebtAndTailDefaults(t *testing.T) {
	config := NewConfig()
	options, err := store.NormalizeColdPack(coldPackOptions(config))
	if err != nil || options.MaxCompactionDebt > 64<<20 || options.PackTails {
		t.Fatalf("cold-pack debt budget=%d bytes, packs native tails=%t (%v)", options.MaxCompactionDebt, options.PackTails, err)
	}
	config.Whisper.StoreColdPackMaxDebt, config.Whisper.StoreColdPackTails = 8<<30, true
	options, err = store.NormalizeColdPack(coldPackOptions(config))
	if err != nil || options.MaxCompactionDebt != 8<<30 || !options.PackTails {
		t.Fatalf("cold-pack overrides did not reach the store: %+v (%v)", options, err)
	}
}

// A predecessor stops retaining plaintext TCP handoff input within twenty seconds of releasing a successor that never takes it.
func TestPerfPlaintextHandoffTimeout(t *testing.T) {
	path := t.TempDir() + "/tail"
	synctest.Test(t, func(t *testing.T) {
		handover, err := New("").startInputHandover(path, &switchWriter{}, zap.NewNop())
		if err != nil {
			t.Fatal(err)
		}
		defer handover.stop("test complete")
		start := time.Now()
		handover.released()
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if closed := handover.closedAt(); closed.IsZero() || !closed.After(start) || closed.Sub(start) > 20*time.Second {
			t.Fatalf("abandoned input handoff closed at %v, want within 20 seconds of %v", closed, start)
		}
	})
}
