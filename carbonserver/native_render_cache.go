package carbonserver

import (
	"context"
	"strconv"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"go.uber.org/zap"
)

type nativeRenderCacheEntry struct {
	reader     *v2read.Reader
	generation uint64
	second     int64
	response   fetchResponse
}

func (listener *CarbonserverListener) fetchNativeWithCache(ctx context.Context, logger *zap.Logger, format responseFormat, targets map[timeRange][]target, tle *traceLogEntries) (fetchResponse, bool, error) {
	native := listener.nativeArchive
	if listener.queryCacheEnabled && listener.queryCache.ec != nil && native.unionClassic &&
		len(listener.globQueryRateLimiters) == 0 && !listener.isQuotaEnabled() &&
		(!listener.trieIndex || listener.emptyClassicTrie()) && len(targets) == 1 {
		for tr, names := range targets {
			// A single native literal can never fall through to mutable
			// classic data. Globs and classic read accounting use the union.
			if len(names) != 1 || !literalRenderTargets([]string{names[0].Name}) {
				break
			}
			if generation, owned := native.reader.RenderGeneration(ctx, names[0].Name); owned {
				return listener.fetchCachedNativeLiteral(ctx, logger, format, targets, tle, tr, names[0], generation)
			}
		}
	}
	result, err := listener.prepareDataProto(ctx, logger, format, targets, tle)
	return result, false, err
}

func (listener *CarbonserverListener) fetchCachedNativeLiteral(ctx context.Context, logger *zap.Logger, format responseFormat, targets map[timeRange][]target, tle *traceLogEntries, tr timeRange, name target, generation uint64) (fetchResponse, bool, error) {
	t0 := time.Now()
	now := listener.nativeArchive.now().Unix()
	key := strconv.AppendQuote(nil, name.Name)
	key = strconv.AppendQuote(key, name.PathExpression)
	key = append(key, ' ')
	key = strconv.AppendInt(key, int64(tr.from), 10)
	key = append(key, ' ')
	key = strconv.AppendInt(key, int64(tr.until), 10)
	key = append(key, format.String()...)
	cacheKey := string(append(key, 0)) // Separate native entries from classic keys.
	reader := listener.nativeArchive.reader
	if cached, ok := listener.queryCache.ec.Get(cacheKey); ok {
		entry := cached.(nativeRenderCacheEntry)
		if entry.reader == reader && entry.generation == generation && entry.second == now {
			tle.CacheDuration = time.Since(t0).Seconds()
			listener.accountRenderCache(tle, true)
			return entry.response, true, nil
		}
	}
	result, err := listener.prepareDataProtoAt(ctx, logger, format, targets, tle, &now)
	if err != nil {
		return result, false, err
	}
	if listener.queryCacheGzip {
		result = listener.gzipFetchResponse(result)
	}
	// Retention and open rollups depend on the clock as well as intake.
	// Replace the entry at this key to bound storage across publications.
	entry := nativeRenderCacheEntry{reader: reader, generation: generation, second: now, response: result}
	listener.queryCache.ec.Set(cacheKey, entry, uint64(len(cacheKey)+fetchResponseSize(result)), 60)
	tle.CacheDuration = time.Since(t0).Seconds()
	listener.accountRenderCache(tle, false)
	return result, false, nil
}
