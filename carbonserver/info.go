package carbonserver

import (
	"context"
	"errors"
	"io"
	"net/http"
	_ "net/http/pprof" // skipcq: GO-S2108
	"os"
	"strings"
	"sync/atomic"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"

	"github.com/go-graphite/carbonzipper/zipper/httpHeaders"
	"github.com/go-graphite/go-carbon/internal/phasecpu"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-whisper"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"go.uber.org/zap"
)

type metricInfo struct {
	aggregationMethod string
	maxRetention      int64
	xFilesFactor      float32
	retentions        []retentionInfo
}

type retentionInfo struct {
	secondsPerPoint int
	numberOfPoints  int
}

func (listener *CarbonserverListener) getMetricInfo(metric string) (metricInfo, error) {
	if listener.v2Reader != nil {
		m, masked, err := listener.v2Reader.MetadataWithMask(context.Background(), metric)
		if err == nil {
			info := metricInfo{aggregationMethod: titleizeAggrMethod(m.AggregationMethod), xFilesFactor: m.XFilesFactor}
			for _, a := range m.Archives {
				info.retentions = append(info.retentions, retentionInfo{int(a.Step), int(a.Points)})
				info.maxRetention = max(info.maxRetention, a.Step*a.Points)
			}
			return info, nil
		}
		if !listener.v2Union || masked || !errors.Is(err, v2read.ErrNotFound) {
			return metricInfo{}, err
		}
	}
	return listener.getClassicMetricInfo(metric)
}

func (listener *CarbonserverListener) getClassicMetricInfo(metric string) (metricInfo, error) {
	metricStore := listener.getMetricStore()
	releaseGuard := func() {}
	defer func() { releaseGuard() }()
	if metricStore != nil {
		ctx, releaseSlot := context.Background(), func() {}
		if metricStore.IncrementalSource() != "" {
			var err error
			if ctx, releaseSlot, releaseGuard, err = guardedStoreRead(context.Background(), metricStore, metric); err != nil {
				releaseGuard = func() {}
				return metricInfo{}, err
			}
		}
		metadata, err := metricStore.Metadata(ctx, metric)
		releaseSlot()
		if err == nil {
			return metricInfoFromShared(metadata), nil
		}
		if listener.legacyWhisperDisabled.Load() || metricStore.IncrementalSource() == "" || !errors.Is(err, store.ErrNotFound) {
			return metricInfo{}, err
		}
	}

	listener.legacyWhisperMu.RLock()
	defer listener.legacyWhisperMu.RUnlock()
	if listener.legacyWhisperDisabled.Load() {
		return metricInfo{}, store.ErrNotFound
	}
	path := listener.whisperData + "/" + strings.ReplaceAll(metric, ".", "/") + ".wsp"
	w, err := whisper.Open(path)
	if err != nil && metricStore != nil && metricStore.IncrementalSource() != "" && errors.Is(err, os.ErrNotExist) {
		// As in fetchFromDisk: admit the retry before taking the guard again.
		releaseGuard()
		releaseGuard = func() {}
		ctx, releaseSlot, guard, admitErr := guardedStoreRead(context.Background(), metricStore, metric)
		if admitErr != nil {
			return metricInfo{}, admitErr
		}
		releaseGuard = guard
		metadata, retryErr := metricStore.Metadata(ctx, metric)
		releaseSlot()
		if retryErr == nil {
			return metricInfoFromShared(metadata), nil
		}
		if !errors.Is(retryErr, store.ErrNotFound) {
			return metricInfo{}, retryErr
		}
	}
	if err != nil {
		return metricInfo{}, err
	}
	defer w.Close()
	info := metricInfo{
		aggregationMethod: titleizeAggrMethod(w.AggregationMethod().String()),
		maxRetention:      int64(w.MaxRetention()),
		xFilesFactor:      w.XFilesFactor(),
	}
	for _, retention := range w.Retentions() {
		info.retentions = append(info.retentions, retentionInfo{retention.SecondsPerPoint(), retention.NumberOfPoints()})
	}
	return info, nil
}

func metricInfoFromShared(metadata store.Metadata) metricInfo {
	info := metricInfo{
		aggregationMethod: titleizeAggrMethod(metadata.AggregationMethod.String()),
		xFilesFactor:      metadata.XFilesFactor,
	}
	for _, retention := range metadata.Retentions {
		info.retentions = append(info.retentions, retentionInfo{retention.SecondsPerPoint(), retention.NumberOfPoints()})
		if retention.MaxRetention() > int(info.maxRetention) {
			info.maxRetention = int64(retention.MaxRetention())
		}
	}
	return info
}

func (listener *CarbonserverListener) infoHandler(wr http.ResponseWriter, req *http.Request) {
	if listener.rejectClosedStore(wr) {
		return
	}
	phasecpu.Set(phasecpu.Info)
	defer phasecpu.Set(phasecpu.Other)
	// URL: /info/?target=the.metric.Name&format=json
	t0 := time.Now()
	ctx := req.Context()

	atomic.AddUint64(&listener.metrics.InfoRequests, 1)

	format := req.FormValue("format")
	metrics := req.Form["target"]

	accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
		zap.String("handler", "info"),
		zap.String("url", req.URL.RequestURI()),
		zap.String("peer", req.RemoteAddr),
	))

	accepts := req.Header["Accept"]
	for _, accept := range accepts {
		if accept == httpHeaders.ContentTypeCarbonAPIv3PB {
			format = "carbonapi_v3_pb"
			break
		}
	}

	if format == "" {
		format = "json"
	}

	formatCode, ok := knownFormats[format]
	if !ok || formatCode == pickleFormat {
		accessLogger.Error("info failed",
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
			accessLogger.Error("info failed",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", err.Error()),
				zap.Int("http_code", http.StatusBadRequest),
			)
			http.Error(wr, "Bad request (unsupported format)",
				http.StatusBadRequest)
			return
		}

		var pv3Request protov3.MultiGlobRequest
		pv3Request.UnmarshalVT(body)

		metrics = pv3Request.Metrics
	}

	accessLogger.With(
		zap.Strings("targets", metrics),
		zap.String("format", format),
	)

	response := protov3.MultiMetricsInfoResponse{}
	// Replica verification asks every holder about the union catalog. Missing
	// names are normal there; failing the entire batch forces a client to bisect
	// it down to individual names. Keep the legacy all-or-nothing response unless
	// a v3 caller explicitly requests partial metadata.
	allowPartial := formatCode == protoV3Format && req.FormValue("allowPartial") == "1"
	var retentionsV2 []*protov2.Retention
	for i, metric := range metrics {
		var info metricInfo
		var err error
		if listener.nativeArchive != nil {
			var fromNative bool
			info, err, fromNative = listener.nativeMetricInfo(ctx, metric)
			if fromNative && err != nil && !missingMetricInfo(err) {
				http.Error(wr, err.Error(), nativeReadStatus(err))
				return
			}
		} else {
			info, err = listener.getMetricInfo(metric)
		}
		if listener.rejectClosedStore(wr) {
			return
		}
		if err != nil {
			atomic.AddUint64(&listener.metrics.NotFound, 1)
			if allowPartial && missingMetricInfo(err) {
				continue
			}
			accessLogger.Error("info served",
				zap.Duration("runtime_seconds", time.Since(t0)),
				zap.String("reason", "metric not found"),
				zap.Int("http_code", http.StatusNotFound),
			)
			http.Error(wr, "Metric not found", http.StatusNotFound)
			return
		}

		rets := make([]*protov3.Retention, 0, 4)
		for _, retention := range info.retentions {
			spp := int64(retention.secondsPerPoint)
			nop := int64(retention.numberOfPoints)
			rets = append(rets, &protov3.Retention{
				SecondsPerPoint: spp,
				NumberOfPoints:  nop,
			})
			// only one metric is enough - first metric
			// TODO include support for multiple metrics
			if i == 0 && formatCode == protoV2Format {
				retentionsV2 = append(retentionsV2, &protov2.Retention{
					SecondsPerPoint: int32(retention.secondsPerPoint),
					NumberOfPoints:  int32(retention.numberOfPoints),
				})
			}
		}

		response.Metrics = append(response.Metrics, &protov3.MetricsInfoResponse{
			Name:              metric,
			ConsolidationFunc: info.aggregationMethod,
			MaxRetention:      info.maxRetention,
			XFilesFactor:      info.xFilesFactor,
			Retentions:        rets,
		})
	}

	if len(response.Metrics) == 0 && !allowPartial {
		accessLogger.Error("info failed",
			zap.String("reason", "Not Found"),
			zap.Int("http_code", http.StatusNotFound),
			zap.Error(errorNotFound{}),
		)
		http.Error(wr, "Not Found", http.StatusNotFound)
		return
	}

	var b []byte
	var err error
	contentType := ""
	switch formatCode {
	case jsonFormat:
		contentType = httpHeaders.ContentTypeJSON
		b, err = protojson.Marshal(response.ProtoReflect().Interface())
	case protoV2Format:
		contentType = httpHeaders.ContentTypeCarbonAPIv2PB
		r := response.Metrics[0]
		response := protov2.InfoResponse{
			Name:              r.Name,
			AggregationMethod: r.ConsolidationFunc,
			MaxRetention:      int32(r.MaxRetention),
			XFilesFactor:      r.XFilesFactor,
			Retentions:        retentionsV2,
		}
		b, err = response.MarshalVT()
	case protoV3Format:
		contentType = httpHeaders.ContentTypeCarbonAPIv3PB
		b, err = response.MarshalVT()
	}

	if err != nil {
		accessLogger.Error("info failed",
			zap.String("reason", "response encode failed"),
			zap.Int("http_code", http.StatusInternalServerError),
			zap.Error(err),
		)
		http.Error(wr, "Failed to encode response: "+err.Error(),
			http.StatusInternalServerError)
		return
	}
	wr.Header().Set("Content-Type", contentType)
	wr.Write(b)

	accessLogger.Info("info served",
		zap.Duration("runtime_seconds", time.Since(t0)),
		zap.Int("http_code", http.StatusOK),
	)
}

// strings.Title is deprecated and for go-carbon, it's only for simple use case.
// no unicode support is needed.
func titleizeAggrMethod(aggr string) string {
	return strings.ToUpper(aggr[:1]) + aggr[1:]
}

func (listener *CarbonserverListener) Info(ctx context.Context, req *protov2.InfoRequest) (result *protov2.InfoResponse, rpcErr error) {
	if err := listener.metricStoreReadError(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	defer func() {
		if err := listener.metricStoreReadError(); err != nil {
			result, rpcErr = nil, status.Error(codes.Unavailable, err.Error())
		}
	}()
	phasecpu.Set(phasecpu.Info)
	defer phasecpu.Set(phasecpu.Other)
	t0 := time.Now()
	atomic.AddUint64(&listener.metrics.InfoRequests, 1)

	metric := req.Name
	var reqPeer string
	if p, ok := peer.FromContext(ctx); ok {
		reqPeer = p.Addr.String()
	}
	accessLogger := TraceContextToZap(ctx, listener.accessLogger.With(
		zap.String("handler", "grpc-info"),
		zap.String("request_payload", req.String()),
		zap.String("peer", reqPeer),
	))

	accessLogger = accessLogger.With(
		zap.Strings("targets", []string{metric}),
		zap.String("format", protoV2Format.String()),
	)

	info, err := listener.getMetricInfo(metric)
	if err != nil {
		atomic.AddUint64(&listener.metrics.NotFound, 1)
		accessLogger.Error("info served",
			zap.Duration("runtime_seconds", time.Since(t0)),
			zap.String("reason", "metric not found"),
			zap.Int("grpc_code", int(codes.NotFound)),
		)
		return nil, status.Error(codes.NotFound, "Metric not found")
	}

	var retentionsV2 []*protov2.Retention
	for _, retention := range info.retentions {
		retentionsV2 = append(retentionsV2, &protov2.Retention{
			SecondsPerPoint: int32(retention.secondsPerPoint),
			NumberOfPoints:  int32(retention.numberOfPoints),
		})
	}

	res := &protov2.InfoResponse{
		Name:              metric,
		AggregationMethod: info.aggregationMethod,
		MaxRetention:      int32(info.maxRetention),
		XFilesFactor:      info.xFilesFactor,
		Retentions:        retentionsV2,
	}

	accessLogger.Info("info served",
		zap.Duration("runtime_seconds", time.Since(t0)),
		zap.Int("grpc_code", int(codes.OK)),
	)
	return res, nil
}
