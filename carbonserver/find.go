package carbonserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	_ "net/http/pprof" // skipcq: GO-S2108
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-graphite/carbonzipper/zipper/httpHeaders"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	pickle "github.com/lomik/og-rek"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"go.uber.org/zap"
)

type findResponse struct {
	data        []byte
	contentType string
	files       int
	lookups     uint32
}

func (listener *CarbonserverListener) findHandler(wr http.ResponseWriter, req *http.Request) {
	if listener.rejectClosedStore(wr) {
		return
	}
	phasecpu.Set(phasecpu.Find)
	defer phasecpu.Set(phasecpu.Other)
	// URL: /metrics/find/?local=1&format=pickle&query=the.metric.path.with.glob

	t0 := time.Now()
	ctx := req.Context()

	atomic.AddUint64(&listener.metrics.FindRequests, 1)

	format := findRequestFormat(req)
	query := req.Form["query"]

	var response *findResponse

	url := req.URL.RequestURI()
	logger := newRequestLogger(ctx, listener.logger,
		zap.String("handler", "find"),
		zap.String("url", url),
		zap.String("peer", req.RemoteAddr),
	)

	accessLogger := newRequestLogger(ctx, listener.accessLogger,
		zap.String("handler", "find"),
		zap.String("url", url),
		zap.String("peer", req.RemoteAddr),
	)

	formatCode, ok := knownFormats[format]
	if !ok {
		accessLogger.Error("find failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "unsupported format"),
			zap.Int("http_code", http.StatusBadRequest),
		)
		http.Error(wr, "Bad request (unsupported format)",
			http.StatusBadRequest)
		return
	}

	if formatCode == protoV3Format {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			accessLogger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", err.Error()),
				zap.Int("http_code", http.StatusBadRequest),
			)
			http.Error(wr, "Bad request (unsupported format)",
				http.StatusBadRequest)
		}

		var pv3Request protov3.MultiGlobRequest
		pv3Request.UnmarshalVT(body)
		query = pv3Request.Metrics
	}

	logger.with(
		zap.Strings("query", query),
		zap.String("format", format),
	)

	accessLogger.with(
		zap.Strings("query", query),
		zap.String("format", format),
	)

	if len(query) == 0 {
		accessLogger.Error("find failed",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "empty query"),
			zap.Int("http_code", http.StatusBadRequest),
		)
		http.Error(wr, "Bad request (no query)", http.StatusBadRequest)
		return
	}

	response, fromCache, err := listener.findResponse(ctx, logger.zap(), t0, formatCode, format, query)
	if listener.rejectClosedStore(wr) {
		return
	}

	if err != nil || response == nil {
		var code int
		var reason string
		var nf errorNotFound
		switch {
		case listener.nativeArchive != nil && errors.Is(err, os.ErrClosed):
			reason = "Native snapshot is closed"
			code = http.StatusServiceUnavailable
		case errors.As(err, &nf):
			reason = "Not Found"
			code = http.StatusNotFound
		default:
			reason = "Internal error while processing request"
			code = http.StatusInternalServerError
		}

		if code != http.StatusNotFound || !listener.doNotLog404s {
			accessLogger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", reason),
				zap.Error(err),
				zap.Int("http_code", code),
			)
		}
		http.Error(wr, fmt.Sprintf("%s (%v)", reason, err), code)

		return
	}

	wr.Header().Set("Content-Type", response.contentType)
	wr.Write(response.data)

	if response.files == 0 {
		// to get an idea how often we search for nothing
		atomic.AddUint64(&listener.metrics.FindZero, 1)
	}

	if ce := accessLogger.check(zap.InfoLevel, "find success"); ce != nil {
		accessLogger.write(ce,
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.Int("Files", response.files),
			zap.Bool("find_cache_enabled", listener.findCacheEnabled),
			zap.Bool("from_cache", fromCache),
			zap.Int("http_code", http.StatusOK),
			zap.Uint32("lookups", response.lookups),
		)
	}
}

func findRequestFormat(req *http.Request) string {
	format := req.FormValue("format")
	for _, accept := range req.Header["Accept"] {
		if accept == httpHeaders.ContentTypeCarbonAPIv3PB {
			return "carbonapi_v3_pb"
		}
	}
	if format == "" {
		return "json"
	}
	return format
}

func (listener *CarbonserverListener) findResponse(ctx context.Context, logger *zap.Logger, t0 time.Time, formatCode responseFormat, format string, query []string) (*findResponse, bool, error) {
	if !listener.findCacheEnabled || listener.usesSharedCatalogCachePolicy() {
		return listener.findMetricsOrNotFound(ctx, logger, t0, formatCode, query)
	}
	key := strings.Join(query, ",") + "&" + format
	result, fromCache, err := getWithCache(logger, listener.findCache, key, listener.discoveryCacheTTL(query), findResponseSize, func() (interface{}, error) {
		return listener.findMetrics(ctx, logger, t0, formatCode, query)
	}, listener.discoveryVersion(query))
	if err != nil {
		return nil, fromCache, err
	}
	listener.prometheus.cacheRequest("find", fromCache)
	if fromCache {
		atomic.AddUint64(&listener.metrics.FindCacheHit, 1)
	} else {
		atomic.AddUint64(&listener.metrics.FindCacheMiss, 1)
	}
	response := result.(*findResponse)
	if response.files == 0 {
		return response, fromCache, errorNotFound{}
	}
	return response, fromCache, nil
}

func (listener *CarbonserverListener) findMetricsOrNotFound(ctx context.Context, logger *zap.Logger, t0 time.Time, format responseFormat, query []string) (*findResponse, bool, error) {
	response, err := listener.findMetrics(ctx, logger, t0, format, query)
	if err == nil && response.files == 0 {
		err = errorNotFound{}
	}
	return response, false, err
}

type errorNotFound struct{}

// skipcq: RVV-B0013
func (err errorNotFound) Error() string {
	return "Not Found"
}

type globs struct {
	Name      string
	Files     []string
	Leafs     []bool
	TrieNodes []*trieNode
	Lookups   uint32
}

// Sizes of cached find and glob results, in bytes.

func findResponseSize(v interface{}) int {
	if r, _ := v.(*findResponse); r != nil {
		return len(r.data)
	}
	return 0
}

func globResponseSize(v interface{}) int {
	if r, _ := v.(*protov2.GlobResponse); r != nil {
		return r.SizeVT()
	}
	return 0
}

func globsSize(v interface{}) int {
	expanded, _ := v.([]globs)
	var size int
	for _, g := range expanded {
		size += len(g.Name) + len(g.Leafs) + 8*len(g.TrieNodes)
		for _, f := range g.Files {
			size += 16 + len(f)
		}
	}
	return size
}

func getProtoV2FindResponse(expandedGlob globs, query string) *protov2.GlobResponse {
	res := &protov2.GlobResponse{
		Name:    query,
		Matches: make([]*protov2.GlobMatch, 0),
	}

	for i, p := range expandedGlob.Files {
		res.Matches = append(res.Matches, &protov2.GlobMatch{Path: p, IsLeaf: expandedGlob.Leafs[i]})
	}

	return res
}

func (listener *CarbonserverListener) findMetrics(ctx context.Context, logger *zap.Logger, t0 time.Time, format responseFormat, names []string) (*findResponse, error) {
	var result findResponse
	var expandedGlobs []globs
	var err error
	if listener.nativeArchive != nil {
		expandedGlobs, err = listener.getNativeFindGlobs(ctx, logger, names)
	} else {
		expandedGlobs, _, err = listener.getExpandedGlobsWithCache(ctx, logger, "find", names)
	}
	if expandedGlobs == nil {
		return nil, err
	}

	switch format {
	case protoV3Format, jsonFormat:
		var err error
		multiResponse := protov3.MultiGlobResponse{}
		for _, glob := range expandedGlobs {
			result.files += len(glob.Files)
			result.lookups += glob.Lookups
			response := protov3.GlobResponse{
				Name:    glob.Name,
				Matches: make([]*protov3.GlobMatch, 0),
			}

			for i, p := range glob.Files {
				response.Matches = append(response.Matches, &protov3.GlobMatch{Path: p, IsLeaf: glob.Leafs[i]})
			}
			multiResponse.Metrics = append(multiResponse.Metrics, &response)
		}
		listener.populateMetricsFoundStat(expandedGlobs)

		switch format {
		case jsonFormat:
			result.contentType = httpHeaders.ContentTypeJSON
			result.data, err = protojson.Marshal(multiResponse.ProtoReflect().Interface())
		case protoV3Format:
			result.contentType = httpHeaders.ContentTypeCarbonAPIv3PB
			result.data, err = multiResponse.MarshalVT()
		}
		if ce := logger.Check(zap.DebugLevel, "will send out response"); ce != nil {
			ce.Write(zap.Any("response", json.RawMessage(result.data)))
		}
		if err != nil {
			logger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "response encode failed"),
				zap.Error(err),
			)
			return nil, err
		}

		return &result, err
	case protoV2Format:
		result.contentType = httpHeaders.ContentTypeProtobuf
		var err error
		response := getProtoV2FindResponse(expandedGlobs[0], names[0])
		result.files += len(expandedGlobs[0].Files)
		result.lookups += expandedGlobs[0].Lookups
		result.data, err = response.MarshalVT()
		result.contentType = httpHeaders.ContentTypeProtobuf
		listener.populateMetricsFoundStat(expandedGlobs)

		if err != nil {
			logger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "response encode failed"),
				zap.Error(err),
			)
			return nil, err
		}

		return &result, err
	case pickleFormat:
		// [{'metric_path': 'metric', 'intervals': [(x,y)], 'isLeaf': True},]
		var metrics []map[string]interface{}
		var m map[string]interface{}
		files := 0
		var lookups uint32

		glob := expandedGlobs[0]
		files += len(glob.Files)
		lookups += glob.Lookups
		for i, p := range glob.Files {
			m = make(map[string]interface{})
			m["metric_path"] = p
			m["isLeaf"] = glob.Leafs[i]

			metrics = append(metrics, m)
		}
		listener.populateMetricsFoundStat(expandedGlobs)
		var buf bytes.Buffer
		pEnc := pickle.NewEncoder(&buf)
		pEnc.Encode(metrics)
		return &findResponse{buf.Bytes(), httpHeaders.ContentTypePickle, files, lookups}, nil
	}
	return nil, nil
}

func (listener *CarbonserverListener) getExpandedGlobs(ctx context.Context, logger *zap.Logger, t0 time.Time, names []string) ([]globs, error) {
	expGlobResultChan := make(chan *ExpandedGlobResponse, len(names))
	for _, name := range names {
		go listener.expandGlobs(ctx, name, expGlobResultChan)
	}
	return listener.collectExpandedGlobs(ctx, logger, t0, names, expGlobResultChan)
}

func (listener *CarbonserverListener) collectExpandedGlobs(ctx context.Context, logger *zap.Logger, t0 time.Time, names []string, expGlobResultChan <-chan *ExpandedGlobResponse) ([]globs, error) {
	var expandedGlobs []globs
	var errors []error
	var err error
	responseCount := 0
GATHER:
	for {
		select {
		case expandedResult := <-expGlobResultChan:
			responseCount++
			glob := globs{
				Name: expandedResult.Name,
			}
			glob.Files, glob.Leafs, glob.TrieNodes, glob.Lookups, err = expandedResult.Files, expandedResult.Leafs, expandedResult.TrieNodes, expandedResult.Lookups, expandedResult.Err
			if err != nil {
				errors = append(errors, fmt.Errorf("%s: %w", expandedResult.Name, err))
			}
			expandedGlobs = append(expandedGlobs, glob)
			if responseCount == len(names) {
				break GATHER
			}

		case <-ctx.Done():
			switch ctx.Err() {
			case context.DeadlineExceeded:
				listener.prometheus.timeoutRequest()
			case context.Canceled:
				listener.prometheus.cancelledRequest()
			}
			return nil, fmt.Errorf("could not expand globs - %s", ctx.Err().Error())
		}
	}

	if len(errors) > 0 {
		if len(errors) == len(names) {
			logger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "can't expand globs"),
				zap.Errors("errors", errors),
			)
			return nil, fmt.Errorf("find failed, can't expand globs: %v", errors)
		} else {
			logger.Warn("find partly failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "can't expand globs for some metrics"),
				zap.Errors("errors", errors),
			)
		}
	}

	logger.Debug("expandGlobs result",
		zap.String("action", "expandGlobs"),
		zap.Strings("metrics", names),
		// zap.String("format", format.String()),
		zap.Any("result", expandedGlobs),
	)
	return expandedGlobs, nil
}

func (listener *CarbonserverListener) getExpandedGlobsWithCache(ctx context.Context, logger *zap.Logger, handler string, queries []string) ([]globs, bool, error) {
	// Exact v2 fetches resolve names from their pinned reader publication, not
	// the periodic discovery projection. Keep native startup reads and v2
	// reads out of discovery caches so a miss cannot hide a new publication.
	if handler == "render" && (listener.v2Reader != nil || listener.canRenderWithoutIndex() && listener.CurrentFileIndex() == nil) && literalRenderTargets(queries) {
		result := make([]globs, 0, len(queries))
		for _, name := range queries {
			// Catalog expansion normalizes whitespace differently by backend.
			// Preserve that behavior for noncanonical expressions.
			if listener.v2Reader != nil && name != strings.TrimSpace(name) {
				expanded, err := listener.getExpandedGlobs(ctx, logger, time.Now(), queries)
				return expanded, false, err
			}
			result = append(result, globs{Name: name, Files: []string{name}, Leafs: []bool{true}})
		}
		return result, false, nil
	}

	key := strings.Join(queries, "&")
	var expandedGlobs interface{}
	var err error
	isCacheHit := false
	if listener.globCacheEnabled && !listener.usesSharedCatalogCachePolicy() {
		expandedGlobs, isCacheHit, err = getWithCache(logger, listener.globCache, key, listener.discoveryCacheTTL(queries), globsSize,
			func() (interface{}, error) {
				return listener.getExpandedGlobs(ctx, logger, time.Now(), queries)
			}, listener.discoveryVersion(queries))
	} else {
		expandedGlobs, err = listener.getExpandedGlobs(ctx, logger, time.Now(), queries)
	}

	var expandedGlobsCasted []globs
	if err == nil {
		expandedGlobsCasted = expandedGlobs.([]globs)
	}

	switch handler {
	case "find":
		if isCacheHit {
			atomic.AddUint64(&listener.metrics.findExpandedGlobsCachedHit, 1)
		} else {
			atomic.AddUint64(&listener.metrics.findExpandedGlobsCacheMiss, 1)
		}
	case "render":
		if isCacheHit {
			atomic.AddUint64(&listener.metrics.renderExpandedGlobsCacheHit, 1)
		} else {
			atomic.AddUint64(&listener.metrics.renderExpandedGlobsCacheMiss, 1)
		}
	}

	return expandedGlobsCasted, isCacheHit, err
}

func (listener *CarbonserverListener) Find(ctx context.Context, req *protov2.GlobRequest) (result *protov2.GlobResponse, rpcErr error) {
	if err := listener.metricStoreReadError(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer func() {
		if err := listener.metricStoreReadError(); err != nil {
			result, rpcErr = nil, status.Error(codes.Unavailable, err.Error())
		}
	}()
	phasecpu.Set(phasecpu.Find)
	defer phasecpu.Set(phasecpu.Other)
	t0 := time.Now()

	atomic.AddUint64(&listener.metrics.FindRequests, 1)

	query := req.Query
	format := protoV2Format.String()
	var reqPeer string
	if p, ok := peer.FromContext(ctx); ok {
		reqPeer = p.Addr.String()
	}

	logger := TraceContextToZap(ctx, listener.logger.With(
		zap.String("handler", "grpc-find"),
		zap.String("request_payload", req.String()),
		zap.String("peer", reqPeer),
	))

	accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
		zap.String("handler", "grpc-find"),
		zap.String("request_payload", req.String()),
		zap.String("peer", reqPeer),
	))

	logger = logger.With(
		zap.Strings("query", []string{query}),
		zap.String("format", format),
	)

	accessLogger = accessLogger.With(
		zap.Strings("query", []string{query}),
		zap.String("format", format),
	)

	var err error
	fromCache := false
	var finalRes *protov2.GlobResponse
	var lookups uint32

	if listener.findCacheEnabled && !listener.usesSharedCatalogCachePolicy() {
		key := query + "&" + format + "grpc"
		var result interface{}
		result, fromCache, err = getWithCache(logger, listener.findCache, key, listener.discoveryCacheTTL([]string{query}), globResponseSize,
			func() (interface{}, error) {
				expandedGlobs, _, err := listener.getExpandedGlobsWithCache(ctx, logger, "find", []string{query})
				if err != nil {
					return nil, err
				}
				listener.populateMetricsFoundStat(expandedGlobs)
				lookups = expandedGlobs[0].Lookups
				finalRes = getProtoV2FindResponse(expandedGlobs[0], query)
				return finalRes, nil
			}, listener.discoveryVersion([]string{query}))
		if err != nil {
			return nil, err
		}

		listener.prometheus.cacheRequest("find", fromCache)
		if fromCache {
			atomic.AddUint64(&listener.metrics.FindCacheHit, 1)
		} else {
			atomic.AddUint64(&listener.metrics.FindCacheMiss, 1)
		}
		finalRes = result.(*protov2.GlobResponse)
	} else {
		expandedGlobs, _, err := listener.getExpandedGlobsWithCache(ctx, logger, "find", []string{query})
		if err != nil {
			return nil, err
		}
		listener.populateMetricsFoundStat(expandedGlobs)
		lookups = expandedGlobs[0].Lookups
		finalRes = getProtoV2FindResponse(expandedGlobs[0], query)
	}

	if len(finalRes.Matches) == 0 {
		finalRes, err = nil, errorNotFound{}
	}

	if err != nil || finalRes == nil {
		var code codes.Code
		var reason string
		var nf errorNotFound
		if errors.As(err, &nf) {
			reason = "Not Found"
			code = codes.NotFound
		} else {
			reason = "Internal error while processing request"
			code = codes.Internal
		}

		if code != codes.NotFound || !listener.doNotLog404s {
			accessLogger.Error("find failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", reason),
				zap.Error(err),
				zap.Int("grpc_code", int(code)),
			)
		}

		return nil, status.Error(code, reason)
	}

	if len(finalRes.Matches) == 0 {
		// to get an idea how often we search for nothing
		atomic.AddUint64(&listener.metrics.FindZero, 1)
	}

	accessLogger.Info("find success",
		zap.Duration("runtime_seconds", time.Since(t0)),
		zap.Int("Files", len(finalRes.Matches)),
		zap.Bool("find_cache_enabled", listener.findCacheEnabled),
		zap.Bool("from_cache", fromCache),
		zap.Int("grpc_code", int(codes.OK)),
		zap.Uint32("lookups", lookups),
	)
	return finalRes, nil
}

func countFilesInExpandedGlobs(expandedGlobs []globs) int {
	var c int
	for _, eg := range expandedGlobs {
		for i := range eg.Files {
			if eg.Leafs[i] {
				c++
			}
		}
	}
	return c
}

func (listener *CarbonserverListener) populateMetricsFoundStat(expandedGlobs []globs) {
	c := countFilesInExpandedGlobs(expandedGlobs)
	atomic.AddUint64(&listener.metrics.findMetricsFoundWithoutResponseCache, uint64(c))
}
