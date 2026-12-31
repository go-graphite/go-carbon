package carbonserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	_ "net/http/pprof" // skipcq: GO-S2108
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"go.uber.org/zap"

	"github.com/go-graphite/carbonzipper/zipper/httpHeaders"
	"github.com/go-graphite/go-carbon/helper"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	"github.com/go-graphite/go-whisper"
	grpcv2 "github.com/go-graphite/protocol/carbonapi_v2_grpc"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	pickle "github.com/lomik/og-rek"
)

type fetchResponse struct {
	data           []byte
	contentType    string
	metricsFetched int
	valuesFetched  int
	memoryUsed     int
	metrics        []string
	// gzipped data is the gzip encoding of the response, see gzipFetchResponse.
	gzipped bool
}

type target struct {
	Name           string
	PathExpression string
}

// TODO: year-2038 problem. need to move over to int64?
type timeRange struct {
	from  int32
	until int32
}

func getTargetNames(targets map[timeRange][]target) []string {
	c := 0
	for _, v := range targets {
		c += len(v)
	}

	names := make([]string, 0, c)
	for _, v := range targets {
		for _, t := range v {
			names = append(names, t.Name)
		}
	}

	return names
}

func stringToInt32(t string) (int32, error) {
	i, err := strconv.Atoi(t)

	if err != nil {
		return int32(i), err // skipcq: GO-E1006
	}

	return int32(i), nil // skipcq: GO-E1006
}

func getFormat(req *http.Request) (responseFormat, error) {
	format := req.FormValue("format")
	if format == "" {
		format = "json"
	}

	for _, accept := range req.Header["Accept"] {
		if accept == httpHeaders.ContentTypeCarbonAPIv3PB {
			format = "carbonapi_v3_pb"
			break
		}
	}

	formatCode, ok := knownFormats[format]
	if !ok {
		return formatCode, fmt.Errorf("Unknown format")
	}

	return formatCode, nil
}

func getProtoV3Targets(request *protov3.MultiFetchRequest) map[timeRange][]target {
	targets := make(map[timeRange][]target)
	for _, t := range request.Metrics {
		tr := timeRange{
			from:  int32(t.StartTime),
			until: int32(t.StopTime),
		}
		targets[tr] = append(targets[tr], target{Name: t.Name, PathExpression: t.PathExpression})
	}
	return targets
}

func getProtoV2Targets(request *protov2.MultiFetchRequest) map[timeRange][]target {
	targets := make(map[timeRange][]target)
	for _, t := range request.Metrics {
		tr := timeRange{
			from:  t.StartTime,
			until: t.StopTime,
		}
		targets[tr] = append(targets[tr], target{Name: t.Name, PathExpression: t.Name})
	}
	return targets
}

func getTargets(req *http.Request, format responseFormat) (map[timeRange][]target, error) {
	targets := make(map[timeRange][]target)

	switch format {
	case protoV3Format:
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return targets, fmt.Errorf("error reading body: %s", err.Error())
		}

		var pv3Request protov3.MultiFetchRequest
		if err := pv3Request.UnmarshalVT(body); err != nil {
			return targets, fmt.Errorf("invalid payload: %s", err.Error())
		}

		targets = getProtoV3Targets(&pv3Request)
	default:
		from, err := stringToInt32(req.FormValue("from"))
		if err != nil {
			return targets, fmt.Errorf("invalid 'from' time")
		}

		until, err := stringToInt32(req.FormValue("until"))
		if err != nil {
			return targets, fmt.Errorf("invalid 'until' time")
		}

		tr := timeRange{from: from, until: until}

		for _, t := range req.Form["target"] {
			targets[tr] = append(targets[tr], target{Name: t, PathExpression: t})
		}
	}

	return targets, nil
}

func (listener *CarbonserverListener) renderHandler(wr http.ResponseWriter, req *http.Request) {
	if listener.rejectClosedStore(wr) {
		return
	}
	phasecpu.Set(phasecpu.Render)
	defer phasecpu.Set(phasecpu.Other)
	// URL: /render/?target=the.metric.Name&format=pickle&from=1396008021&until=1396022421
	t0 := time.Now()
	ctx := req.Context()

	atomic.AddUint64(&listener.metrics.RenderRequests, 1)

	url := req.URL.RequestURI()
	accessLogger := newRequestLogger(ctx, listener.accessLogger,
		zap.String("handler", "render"),
		zap.String("url", url),
		zap.String("peer", req.RemoteAddr),
	)

	format, err := getFormat(req)
	if err != nil {
		accessLogger.Error("fetch failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", err.Error()),
			zap.Int("http_code", http.StatusBadRequest),
		)
		http.Error(wr, fmt.Sprintf("Bad request: %s", err), http.StatusBadRequest)
		return
	}

	accessLogger.with(zap.String("format", format.String()))

	targets, err := getTargets(req, format)
	if err != nil {
		accessLogger.Error("fetch failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", err.Error()),
			zap.Int("http_code", http.StatusBadRequest),
		)
		http.Error(wr, fmt.Sprintf("Bad request: %s", err), http.StatusBadRequest)
		return
	}

	tgs := getTargetNames(targets)
	if listener.renderNeedsIndex(tgs) {
		http.Error(wr, "Service unavailable (index not ready)", http.StatusServiceUnavailable)
		return
	}
	accessLogger.with(zap.Strings("targets", tgs))

	logger := newRequestLogger(ctx, listener.logger,
		zap.String("handler", "render"),
		zap.String("url", url),
		zap.String("peer", req.RemoteAddr),
		zap.Strings("targets", tgs),
		zap.String("format", format.String()),
	)

	tle := &traceLogEntries{}
	if listener.renderTraceLoggingEnabled {
		defer func() {
			if ce := logger.check(zap.InfoLevel, "render trace"); ce != nil {
				tle.TotalDuration = float64(time.Since(t0)) / float64(time.Second)
				logger.write(ce, zap.Any("trace_log_entries", *tle))
			}
		}()
	}
	// Make sure we log which metric caused a panic()
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic recovered",
				zap.Stack("stack"),
				zap.Any("error", r),
			)
			accessLogger.Error("fetch failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "panic during serving the request"),
				zap.Stack("stack"),
				zap.Any("error", r),
				zap.Int("http_code", http.StatusInternalServerError),
			)
			http.Error(wr, "Panic occurred, see logs for more information", http.StatusInternalServerError)
		}
	}()

	response, fromCache, err := listener.fetchWithCache(ctx, logger.zap(), format, targets, tle)
	tle.FetchSize = response.memoryUsed
	if listener.rejectClosedStore(wr) {
		return
	}
	tle.MetricsFetched = response.metricsFetched
	tle.ValuesFetched = response.valuesFetched

	wr.Header().Set("Content-Type", response.contentType)
	if err != nil {
		var globError nativeRenderGlobError
		if listener.nativeArchive != nil && !errors.As(err, &globError) {
			http.Error(wr, err.Error(), nativeReadStatus(err))
			return
		}
		accessLogger.Error("fetch failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "failed to read data"),
			zap.Int("http_code", http.StatusBadRequest),
			zap.Error(err),
		)
		http.Error(wr, fmt.Sprintf("Bad request (%s)", err), http.StatusBadRequest)
		return
	}

	if response.metricsFetched == 0 && !listener.emptyResultOk {
		if !listener.doNotLog404s {
			accessLogger.Error("fetch failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "no metrics found"),
				zap.Int("http_code", http.StatusNotFound),
				zap.Error(err),
			)
		}
		http.Error(wr, "Bad request (Not Found)", http.StatusNotFound)
		return
	}

	if listener.internalStatsDir != "" {
		listener.UpdateMetricsAccessTimesByRequest(response.metrics)
	}

	if err := writeRenderResponse(wr, req, response); err != nil {
		logger.Error("failed to write decoded cached response", zap.Error(err))
	}

	atomic.AddUint64(&listener.metrics.FetchSize, uint64(response.memoryUsed))
	if ce := logger.check(zap.InfoLevel, "fetch served"); ce != nil {
		logger.write(ce,
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.Bool("query_cache_enabled", listener.queryCacheEnabled),
			zap.Bool("from_cache", fromCache),
			zap.Int("metrics_fetched", response.metricsFetched),
			zap.Int("values_fetched", response.valuesFetched),
			zap.Int("memory_used_bytes", response.memoryUsed),
			zap.Int("http_code", http.StatusOK),
		)
	}
}

func (listener *CarbonserverListener) getRenderCacheKeyAndSize(targets map[timeRange][]target, format string) (string, uint64) {
	if metricStore := listener.getMetricStore(); metricStore != nil {
		format += "&store=" + strconv.FormatUint(metricStore.ReadCacheEpoch(), 16)
	}
	key := ""
	if listener.queryCacheCanonicalKeys.Load() {
		key = canonicalRenderCacheKey(targets, format)
	} else {
		key = legacyRenderCacheKey(targets, format)
	}
	size := uint64(100 * 1024 * 1024)
	renderRequests := atomic.LoadUint64(&listener.metrics.RenderRequests)
	fetchSize := atomic.LoadUint64(&listener.metrics.FetchSize)
	if renderRequests > 0 {
		size = fetchSize / renderRequests
	}
	return key, size
}

func legacyRenderCacheKey(targets map[timeRange][]target, format string) string {
	targetKeys := make([]string, 0, len(targets))
	for tr, ts := range targets {
		names := make([]string, 0, len(ts))
		for _, t := range ts {
			names = append(names, t.Name+"&"+strconv.FormatUint(helper.HashString(t.PathExpression), 16))
		}
		targetKeys = append(targetKeys, fmt.Sprintf("%s&%d&%d", strings.Join(names, "&"), tr.from, tr.until))
	}
	return fmt.Sprintf("%s&%s", strings.Join(targetKeys, "&"), format)
}

func (listener *CarbonserverListener) fetchWithCache(ctx context.Context, logger *zap.Logger, format responseFormat, targets map[timeRange][]target, tle *traceLogEntries) (fetchResponse, bool, error) {
	logger = logger.WithLazy(
		zap.String("function", "fetchWithCache"),
	)
	if listener.nativeArchive != nil {
		return listener.fetchNativeWithCache(ctx, logger, format, targets, tle)
	}
	fromCache := false
	var err error

	var response fetchResponse
	if listener.queryCacheEnabled {
		key, _ := listener.getRenderCacheKeyAndSize(targets, format.String())
		var res interface{}
		cacheT0 := time.Now()
		res, fromCache, err = getWithCache(logger, listener.queryCache, key, 60, fetchResponseSize,
			func() (interface{}, error) {
				response, err := listener.prepareDataProto(ctx, logger, format, targets, tle)
				if err != nil || !listener.queryCacheGzip {
					return response, err
				}
				return listener.gzipFetchResponse(response), nil
			})
		tle.CacheDuration = float64(time.Since(cacheT0)) / float64(time.Second)
		if err == nil {
			response = res.(fetchResponse)
			listener.accountRenderCache(tle, fromCache)
		}
	} else {
		response, err = listener.prepareDataProto(ctx, logger, format, targets, tle)
	}
	return response, fromCache, err
}

func (listener *CarbonserverListener) accountRenderCache(tle *traceLogEntries, hit bool) {
	listener.prometheus.cacheRequest("query", hit)
	if hit {
		atomic.AddUint64(&listener.metrics.QueryCacheHit, 1)
	} else {
		atomic.AddUint64(&listener.metrics.QueryCacheMiss, 1)
	}
	tle.FromCache = hit
}

func getUniqueMetricNames(targets map[timeRange][]target) []string {
	metricMap := make(map[string]bool)
	for _, ts := range targets {
		for _, metric := range ts {
			metricMap[metric.Name] = true
		}
	}
	metricNames := make([]string, len(metricMap))
	i := 0
	for k := range metricMap {
		metricNames[i] = k
		i++
	}
	return metricNames
}

func getMetricGlobMapFromExpandedGlobs(expandedGlobs []globs) map[string]globs {
	metricGlobMap := make(map[string]globs)
	for _, expandedGlob := range expandedGlobs {
		metricGlobMap[strings.ReplaceAll(expandedGlob.Name, "/", ".")] = expandedGlob
	}
	return metricGlobMap
}

func getStreamingChannelSize(filesCount int) int {
	channelSize := 100
	if filesCount < channelSize {
		channelSize = filesCount
	}
	return channelSize
}

func (listener *CarbonserverListener) prepareDataStream(ctx context.Context, format responseFormat, targets map[timeRange][]target, metricGlobMap map[string]globs, responseChan chan<- response) {
	defer close(responseChan)
	listener.fetchTargets(ctx, format, targets, metricGlobMap, func(r response) { responseChan <- r })
}

// fetchTargets passes each fetched series to emit, in the caller's goroutine.
func (listener *CarbonserverListener) fetchTargets(ctx context.Context, format responseFormat, targets map[timeRange][]target, metricGlobMap map[string]globs, emit func(response)) {
	for tr, ts := range targets {
		for _, metric := range ts {
			select {
			case <-ctx.Done():
				return
			default:
			}
			fromTime := tr.from
			untilTime := tr.until

			listener.logger.Debug("fetching data...")
			if expandedResult, ok := metricGlobMap[metric.Name]; ok {
				files, leafs, trieNodes := expandedResult.Files, expandedResult.Leafs, expandedResult.TrieNodes
				if len(files) > listener.maxMetricsRendered {
					listener.accessLogger.Error(
						"rendering too many metrics",
						zap.Int("limit", listener.maxMetricsRendered),
						zap.Int("files", len(files)),
						zap.Int("leafs", len(leafs)),
						zap.Int("trieNodes", len(trieNodes)),
					)
					if len(files) > listener.maxMetricsRendered {
						files = files[:listener.maxMetricsRendered]
					}
					if len(leafs) > listener.maxMetricsRendered {
						leafs = leafs[:listener.maxMetricsRendered]
					}
					if len(trieNodes) > listener.maxMetricsRendered {
						trieNodes = trieNodes[:listener.maxMetricsRendered]
					}
				}

				metricsCount := 0
				for i := range files {
					if leafs[i] {
						metricsCount++
					}
				}
				listener.accessLogger.Debug("expandGlobs result",
					zap.String("handler", "render"),
					zap.String("action", "expandGlobs"),
					zap.String("metric", metric.Name),
					zap.Int("metrics_count", metricsCount),
					zap.Int32("from", fromTime),
					zap.Int32("until", untilTime),
				)
				var res []response
				var err error
				if format == protoV2Format || format == jsonFormat {
					res, err = listener.fetchData(ctx, metric.Name, "", files, leafs, trieNodes, fromTime, untilTime)
				} else {
					// FIXME: why should we pass metric name instead of path Expression and fill it in afterwards?
					res, err = listener.fetchData(ctx, metric.Name, metric.Name, files, leafs, trieNodes, fromTime, untilTime)
					for i := range res {
						res[i].PathExpression = metric.PathExpression
					}
				}
				if err != nil {
					listener.accessLogger.Error("error while fetching the data",
						zap.Error(err),
					)
					continue
				}
				for i := range res {
					emit(res[i])
				}
			} else {
				listener.accessLogger.Debug("expand globs returned an error",
					zap.String("metricName", metric.Name))
				continue
			}
		}
	}
}

func (listener *CarbonserverListener) prepareDataProto(ctx context.Context, logger *zap.Logger, format responseFormat, targets map[timeRange][]target, tle *traceLogEntries) (fetchResponse, error) {
	return listener.prepareDataProtoAt(ctx, logger, format, targets, tle, nil)
}

func (listener *CarbonserverListener) prepareDataProtoAt(ctx context.Context, logger *zap.Logger, format responseFormat, targets map[timeRange][]target, tle *traceLogEntries, cacheSecond *int64) (fetchResponse, error) {
	contentType := "application/text"
	var b []byte
	var metricsFetched int
	var memoryUsed int
	var valuesFetched int

	var multiv3 protov3.MultiFetchResponse
	var multiv2 protov2.MultiFetchResponse
	var responsesV2 []response
	var wireSizeV2 int

	fastV2 := format == protoV2Format && listener.v2Reader != nil
	collect := func(r response) {
		switch {
		case fastV2:
			responsesV2 = append(responsesV2, r)
		case format == protoV2Format || format == jsonFormat:
			multiv2.Metrics = append(multiv2.Metrics, r.proto2())
		default:
			multiv3.Metrics = append(multiv3.Metrics, r.proto3())
		}
	}
	var err error
	if native := listener.nativeArchive; native != nil {
		if native.unionClassic {
			err = listener.renderNativeUnion(ctx, logger, targets, cacheSecond, collect)
		} else {
			err = native.fetchTargets(ctx, targets, collect)
		}
		if err != nil {
			var globError nativeRenderGlobError
			if errors.As(err, &globError) {
				return fetchResponse{contentType: contentType}, err
			}
			return fetchResponse{}, err
		}
	} else {
		metricNames := getUniqueMetricNames(targets)
		expansionT0 := time.Now()
		var expandedGlobs []globs
		expandedGlobs, tle.FindFromCache, err = listener.getExpandedGlobsWithCache(ctx, logger, "render", metricNames)
		tle.GlobExpansionDuration = time.Since(expansionT0).Seconds()
		if expandedGlobs == nil {
			return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
		}
		metricGlobMap := getMetricGlobMapFromExpandedGlobs(expandedGlobs)
		// Collect directly: a buffered channel and goroutine per request cost
		// more than the typical single-series fetch they would overlap with.
		prepareT0 := time.Now()
		listener.fetchTargets(ctx, format, targets, metricGlobMap, collect)
		tle.PrepareDuration = time.Since(prepareT0).Seconds()
	}

	var metrics []string

	if listener.checkRequestCtx(ctx) != nil {
		err := fmt.Errorf("time out while preparing data proto")
		return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
	}

	switch {
	case fastV2:
		if len(responsesV2) == 0 {
			return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
		}
		metricsFetched = len(responsesV2)
		for i := range responsesV2 {
			r := &responsesV2[i]
			size := renderProtoV2MetricSize(r)
			metrics = append(metrics, r.Name)
			valuesFetched += len(r.Values)
			memoryUsed += size
			wireSizeV2 += renderProtoV2DelimitedSize(size)
		}
	case format == jsonFormat || format == protoV2Format:
		if len(multiv2.Metrics) == 0 && format == protoV2Format {
			return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
		}
		metricsFetched = len(multiv2.Metrics)
		for i := range multiv2.Metrics {
			metrics = append(metrics, multiv2.Metrics[i].Name)
			memoryUsed += multiv2.Metrics[i].SizeVT()
			valuesFetched += len(multiv2.Metrics[i].Values)
		}
	default:
		if len(multiv3.Metrics) == 0 && format == protoV3Format {
			return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
		}

		metricsFetched = len(multiv3.Metrics)
		for i := range multiv3.Metrics {
			metrics = append(metrics, multiv3.Metrics[i].Name)
			memoryUsed += multiv3.Metrics[i].SizeVT()
			valuesFetched += len(multiv3.Metrics[i].Values)
		}
	}

	marshalT0 := time.Now()
	switch format {
	// We still keep old json format, because it's painful to deal with math.NaN that can occur in new format.
	case jsonFormat:
		contentType = "application/json"
		if listener.v2Reader != nil {
			b, err = marshalRenderJSON(&multiv2)
		} else {
			b, err = protojson.Marshal(multiv2.ProtoReflect().Interface())
		}
	case protoV2Format:
		contentType = httpHeaders.ContentTypeCarbonAPIv2PB
		if fastV2 {
			b, err = marshalRenderProtoV2(responsesV2, wireSizeV2), nil
		} else {
			b, err = multiv2.MarshalVT()
		}
	case protoV3Format:
		contentType = httpHeaders.ContentTypeCarbonAPIv3PB
		b, err = multiv3.MarshalVT()
	case pickleFormat:
		// transform protobuf data into what pickle expects
		// [{'start': 1396271100, 'step': 60, 'Name': 'metric',
		// 'values': [9.0, 19.0, None], 'end': 1396273140}

		var response []map[string]interface{}

		for _, metric := range multiv3.GetMetrics() {
			m := make(map[string]interface{})
			m["start"] = metric.StartTime
			m["step"] = metric.StepTime
			m["end"] = metric.StopTime
			m["name"] = metric.Name
			m["pathExpression"] = metric.PathExpression
			m["xFilesFactor"] = metric.XFilesFactor
			m["consolidationFunc"] = metric.ConsolidationFunc

			mv := make([]interface{}, len(metric.Values))
			for i, p := range metric.Values {
				if math.IsNaN(metric.Values[i]) {
					mv[i] = nil
				} else {
					mv[i] = p
				}
			}

			m["values"] = mv
			response = append(response, m)
		}

		contentType = httpHeaders.ContentTypePickle
		var buf bytes.Buffer
		pEnc := pickle.NewEncoder(&buf)
		err = pEnc.Encode(response)
		b = buf.Bytes()
	default:
		err = fmt.Errorf("unknown format: %v", format)
	}
	tle.MarshalDuration = float64(time.Since(marshalT0)) / float64(time.Second)

	if err != nil {
		return fetchResponse{nil, contentType, 0, 0, 0, nil, false}, err
	}
	return fetchResponse{b, contentType, metricsFetched, valuesFetched, memoryUsed, metrics, false}, nil
}

// Small renders do not need the buffer reserved for a large glob. Count files
// rather than fetching them here; directories and failed reads only overestimate
// the number of responses. Keep the existing upper bound for large requests.
func renderResponseBufferSize(targets map[timeRange][]target, metricGlobMap map[string]globs) int {
	const limit = 1000
	var size int
	for _, ts := range targets {
		for _, metric := range ts {
			size += min(len(metricGlobMap[metric.Name].Files), limit-size)
			if size == limit {
				return size
			}
		}
	}
	return size
}

func (listener *CarbonserverListener) fetchData(ctx context.Context, metric, pathExpression string, files []string, leafs []bool, trieNodes []*trieNode, fromTime, untilTime int32) ([]response, error) {
	var multi []response
	var errs []error
	var wg sync.WaitGroup
	var mu sync.Mutex
	var maxFetchDataGoroutines int
	// listener.maxFetchDataGoroutines is the maximum number of goroutines you want to allow
	// but < 0 is always wrong
	if listener.maxFetchDataGoroutines > 0 {
		maxFetchDataGoroutines = listener.maxFetchDataGoroutines
	} else {
		maxFetchDataGoroutines = 2 * runtime.GOMAXPROCS(0)
	}
	fetch := func(i int, fileName string) {
		if ctx.Err() != nil {
			return
		}
		if !leafs[i] {
			listener.logger.Debug("skipping directory", zap.String("PathExpression", pathExpression),
				zap.String("metricName", metric), zap.String("fileName", fileName))
			// can't fetch a directory
			return
		}
		response, err := listener.fetchSingleMetric(ctx, fileName, pathExpression, fromTime, untilTime)
		mu.Lock()
		defer mu.Unlock()
		if err == nil {
			multi = append(multi, response)
			if listener.trieIndex {
				readBytesNumber := int64(len(response.Values) * whisper.PointSize) // bytes read from the disc, 12 bytes for each point
				if len(trieNodes) > i {
					trieNodes[i].incrementReadBytesMetric(readBytesNumber)
				}
			}
		} else {
			errs = append(errs, err)
		}
	}
	if len(files) == 1 {
		// Most targets name one series; fetching it needs no fan-out.
		fetch(0, files[0])
	} else {
		// Reuse each worker's stack across metrics. Starting one goroutine
		// per metric repeatedly grows and frees the deep storage read stack.
		workers := min(len(files), maxFetchDataGoroutines)
		var next atomic.Int64
		next.Store(int64(workers))
		for worker := range workers {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				for ; i < len(files) && ctx.Err() == nil; i = int(next.Add(1) - 1) {
					fetch(i, files[i])
				}
			}(worker)
		}
		wg.Wait()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(errs) != 0 {
		listener.logger.Warn("errors occur while fetching data",
			zap.Any("errors", errs),
		)
	}
	return multi, nil
}

func (listener *CarbonserverListener) streamMetrics(stream grpcv2.CarbonV2_RenderServer, responseChan <-chan response) (metricsFetched, valuesFetched, fetchSize int, err error) {
	var metricAccessBatch []string
	for renderResponse := range responseChan {
		protoRes := renderResponse.proto2()
		fetchSize += protoRes.SizeVT()
		err = stream.Send(protoRes)
		if err != nil {
			return
		}
		metricsFetched++
		valuesFetched += len(renderResponse.Values)
		if listener.internalStatsDir != "" {
			metricAccessBatch = append(metricAccessBatch, renderResponse.Name)
		}
	}
	if listener.internalStatsDir != "" {
		listener.UpdateMetricsAccessTimesByRequest(metricAccessBatch)
	}
	return
}

// Render implements Render rpc of CarbonV2 gRPC service
func (listener *CarbonserverListener) Render(req *protov2.MultiFetchRequest, stream grpcv2.CarbonV2_RenderServer) (rpcErr error) {
	if err := listener.metricStoreReadError(); err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	defer func() {
		if err := listener.metricStoreReadError(); err != nil {
			rpcErr = status.Error(codes.Unavailable, err.Error())
		}
	}()
	phasecpu.Set(phasecpu.Render)
	defer phasecpu.Set(phasecpu.Other)
	t0 := time.Now()
	ctx := stream.Context()

	var reqPeer string
	p, ok := peer.FromContext(stream.Context())
	if ok {
		reqPeer = p.Addr.String()
	}

	atomic.AddUint64(&listener.metrics.RenderRequests, 1)

	accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
		zap.String("handler", "grpc-render"),
		zap.String("request_payload", req.String()),
		zap.String("peer", reqPeer),
	))

	format := protoV2Format

	targets := getProtoV2Targets(req)
	tgs := getTargetNames(targets)
	if listener.renderNeedsIndex(tgs) {
		return status.Error(codes.Unavailable, "Service unavailable (index not ready)")
	}
	accessLogger = accessLogger.With(
		zap.String("format", format.String()),
		zap.Strings("targets", tgs),
	)

	logger := TraceContextToZap(ctx, listener.logger.With(
		zap.String("handler", "grpc-render"),
		zap.String("request_payload", req.String()),
		zap.Strings("targets", tgs),
		zap.String("format", format.String()),
		zap.String("peer", reqPeer),
	))

	tle := &traceLogEntries{}
	if listener.renderTraceLoggingEnabled {
		defer func() {
			tle.TotalDuration = float64(time.Since(t0)) / float64(time.Second)
			logger.Info("render trace", zap.Any("trace_log_entries", *tle))
		}()
	}
	// Make sure we log which metric caused a panic()
	defer func() {
		if r := recover(); r != nil {
			logger.Error("panic recovered",
				zap.Stack("stack"),
				zap.Any("error", r),
			)
			accessLogger.Error("fetch failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "panic during serving the request"),
				zap.Stack("stack"),
				zap.Any("error", r),
				zap.Int("http_code", http.StatusInternalServerError),
			)
			rpcErr = status.New(codes.Internal, "Panic occurred, see logs for more information").Err()
		}
	}()

	metricsFetched := 0
	valuesFetched := 0
	fetchSize := 0

	fetchMetricsFunc := func() (chan response, error) {
		metricNames := getUniqueMetricNames(targets)
		// TODO: pipeline?
		expansionT0 := time.Now()
		expandedGlobs, isExpandCacheHit, err := listener.getExpandedGlobsWithCache(ctx, logger, "render", metricNames)
		tle.GlobExpansionDuration = float64(time.Since(expansionT0)) / float64(time.Second)
		tle.FindFromCache = isExpandCacheHit
		if expandedGlobs == nil {
			if err != nil {
				return nil, status.New(codes.InvalidArgument, err.Error()).Err()
			}
		}
		metricGlobMap := getMetricGlobMapFromExpandedGlobs(expandedGlobs)
		tle.MetricGlobMapLength = len(metricGlobMap)
		filesCount := countFilesInExpandedGlobs(expandedGlobs)
		prepareChan := make(chan response, getStreamingChannelSize(filesCount))
		go func() {
			prepareT0 := time.Now()
			listener.prepareDataStream(ctx, format, targets, metricGlobMap, prepareChan)
			tle.PrepareDuration = float64(time.Since(prepareT0)) / float64(time.Second)
		}()
		return prepareChan, nil
	}

	responseChanToStream, fromCache, err := listener.renderResponseChannel(targets, format, tle, fetchMetricsFunc)

	if err == nil {
		streamT0 := time.Now()
		metricsFetched, valuesFetched, fetchSize, err = listener.streamMetrics(stream, responseChanToStream)
		tle.StreamDuration = float64(time.Since(streamT0)) / float64(time.Second)
	}

	tle.FetchSize = fetchSize
	tle.MetricsFetched = metricsFetched
	tle.ValuesFetched = valuesFetched
	if err != nil {
		accessLogger.Error("fetch failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "stream send failed"),
			zap.Error(err),
		)
		return err
	}

	if listener.checkRequestCtx(ctx) != nil {
		return status.New(codes.DeadlineExceeded, "time out while preparing data proto").Err()
	}

	if metricsFetched == 0 && !listener.emptyResultOk {
		if !listener.doNotLog404s {
			accessLogger.Error("fetch failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "no metrics found"),
				zap.Error(err),
			)
		}
		return status.New(codes.NotFound, "no metrics found").Err()
	}

	atomic.AddUint64(&listener.metrics.FetchSize, uint64(fetchSize))
	logger.Info("fetch served",
		zap.Duration("runtime_seconds", time.Since(t0)),
		zap.Bool("query_cache_enabled", listener.streamingQueryCacheEnabled),
		zap.Bool("from_cache", fromCache),
		zap.Int("metrics_fetched", metricsFetched),
		zap.Int("values_fetched", valuesFetched),
		zap.Int("http_code", http.StatusOK),
	)

	return nil
}

func (listener *CarbonserverListener) renderResponseChannel(targets map[timeRange][]target, format responseFormat, tle *traceLogEntries, fetchMetrics func() (chan response, error)) (chan response, bool, error) {
	if !listener.streamingQueryCacheEnabled {
		responseChan, err := fetchMetrics()
		return responseChan, false, err
	}
	key, size := listener.getRenderCacheKeyAndSize(targets, format.String()+"grpc")
	cacheT0 := time.Now()
	item := listener.queryCache.getQueryItem(key, size, 60)
	res, found := item.FetchOrLock()
	responseChan, fromCache, err := listener.renderCachedResponseChannel(item, res, found, fetchMetrics, tle, cacheT0)
	toggle := float64(time.Since(cacheT0)) / float64(time.Second)
	if err != nil || responseChan == nil {
		tle.CacheDuration = toggle
	}
	listener.prometheus.cacheRequest("query", fromCache)
	tle.FromCache = fromCache
	return responseChan, fromCache, err
}

func (listener *CarbonserverListener) renderCachedResponseChannel(item *QueryItem, res interface{}, found bool, fetchMetrics func() (chan response, error), tle *traceLogEntries, cacheT0 time.Time) (chan response, bool, error) {
	if !found {
		atomic.AddUint64(&listener.metrics.QueryCacheMiss, 1)
		responseChan, err := fetchMetrics()
		if err != nil {
			item.StoreAbort()
			return nil, false, err
		}
		stream := make(chan response, cap(responseChan))
		go storeAndStreamRenderResponses(item, responseChan, stream, tle, cacheT0)
		return stream, false, nil
	}
	if res == nil {
		return nil, false, fmt.Errorf("invalid cache record for the request")
	}
	atomic.AddUint64(&listener.metrics.QueryCacheHit, 1)
	cachedResponses := res.([]response)
	stream := make(chan response, getStreamingChannelSize(len(cachedResponses)))
	go streamCachedRenderResponses(cachedResponses, stream, tle, cacheT0)
	return stream, true, nil
}

func storeAndStreamRenderResponses(item *QueryItem, responseChan <-chan response, stream chan<- response, tle *traceLogEntries, cacheT0 time.Time) {
	var responses []response
	for r := range responseChan {
		responses = append(responses, r)
		stream <- r
	}
	close(stream)
	item.StoreAndUnlock(responses)
	tle.CacheDuration = float64(time.Since(cacheT0)) / float64(time.Second)
}

func streamCachedRenderResponses(responses []response, stream chan<- response, tle *traceLogEntries, cacheT0 time.Time) {
	for _, r := range responses {
		stream <- r
	}
	close(stream)
	tle.CacheDuration = float64(time.Since(cacheT0)) / float64(time.Second)
}

type traceLogEntries struct {
	FromCache             bool    `json:"from_cache"`
	FindFromCache         bool    `json:"find_from_cache"`
	FetchSize             int     `json:"fetch_size"`
	MetricsFetched        int     `json:"metrics_fetched"`
	ValuesFetched         int     `json:"values_fetched"`
	GlobExpansionDuration float64 `json:"glob_expansion_duration"`
	CacheDuration         float64 `json:"cache_duration"`
	PrepareDuration       float64 `json:"prepare_duration"`
	StreamDuration        float64 `json:"stream_duration"`
	MarshalDuration       float64 `json:"marshal_duration"`
	TotalDuration         float64 `json:"total_duration"`
	MetricGlobMapLength   int     `json:"metric_glob_map_length"`
}
