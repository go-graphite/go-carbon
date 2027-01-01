package carbon

import (
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/persister"
)

// The default write cache admits 1,000,000 points, uses the max writeout strategy and allocates 0 Bloom filter bits unless configured.
func TestPerfLegacyCacheDefaults(t *testing.T) {
	settings := NewConfig().Cache
	if settings.MaxSize != 1_000_000 || settings.WriteStrategy != "max" || settings.BloomSize != 0 {
		t.Fatalf("unexpected write-cache defaults: %+v", settings)
	}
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

// Carbonserver defaults its HTTP read, write and idle timeouts to 60 seconds each.
func TestPerfCarbonserverHTTPTimeouts(t *testing.T) {
	settings := NewConfig().Carbonserver
	if settings.ReadTimeout.Value() != time.Minute || settings.WriteTimeout.Value() != time.Minute || settings.IdleTimeout.Value() != time.Minute {
		t.Fatalf("unexpected HTTP timeouts: read=%v write=%v idle=%v", settings.ReadTimeout, settings.WriteTimeout, settings.IdleTimeout)
	}
}

// Carbonserver defaults to a 300-second catalog scan interval and a max-globs setting of 100.
func TestPerfCarbonserverScanAndGlobLimits(t *testing.T) {
	settings := NewConfig().Carbonserver
	if settings.ScanFrequency.Value() != 300*time.Second || settings.MaxGlobs != 100 {
		t.Fatalf("unexpected discovery limits: scan=%v globs=%d", settings.ScanFrequency.Value(), settings.MaxGlobs)
	}
}

// Carbonserver enables find, glob and render caches by default, with a size setting of 0 MiB for each and streaming render caching off.
func TestPerfCarbonserverQueryCacheDefaults(t *testing.T) {
	settings := NewConfig().Carbonserver
	if !settings.FindCacheEnabled || !settings.GlobCacheEnabled || !settings.QueryCacheEnabled || settings.StreamingQueryCacheEnabled {
		t.Fatalf("unexpected enabled caches: find=%t glob=%t render=%t streaming=%t", settings.FindCacheEnabled, settings.GlobCacheEnabled, settings.QueryCacheEnabled, settings.StreamingQueryCacheEnabled)
	}
	if settings.FindCacheSizeMB != 0 || settings.GlobCacheSizeMB != 0 || settings.QueryCacheSizeMB != 0 {
		t.Fatalf("unexpected cache size settings: find=%d glob=%d render=%d", settings.FindCacheSizeMB, settings.GlobCacheSizeMB, settings.QueryCacheSizeMB)
	}
}

// Cold packing pauses at 64 MiB of compaction debt by default and does not repack native tails unless requested.
func TestPerfColdPackDebtAndTailDefaults(t *testing.T) {
	config := NewConfig()
	options, err := store.NormalizeColdPack(coldPackOptions(config))
	if err != nil || options.MaxCompactionDebt != 64<<20 || options.PackTails {
		t.Fatalf("unexpected cold-pack defaults: %+v (%v)", options, err)
	}
	config.Whisper.StoreColdPackMaxDebt, config.Whisper.StoreColdPackTails = 8<<30, true
	options, err = store.NormalizeColdPack(coldPackOptions(config))
	if err != nil || options.MaxCompactionDebt != 8<<30 || !options.PackTails {
		t.Fatalf("cold-pack overrides did not reach the store: %+v (%v)", options, err)
	}
}

// A predecessor keeps plaintext TCP handoff available for up to 20 seconds by default.
func TestPerfPlaintextHandoffTimeout(t *testing.T) {
	if inputHandoffTimeout != 20*time.Second {
		t.Fatalf("default input handoff timeout: %v", inputHandoffTimeout)
	}
}
