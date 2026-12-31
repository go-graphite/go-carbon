package carbonserver

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"unsafe"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/go-graphite/go-carbon/prom"
	"go.uber.org/zap"
)

const (
	promSelectPath      = prom.SelectPath
	promLabelsPath      = "/prom/v1/labels"
	promLabelValuesPath = "/prom/v1/label_values"
)

const promSelectDecodedBytesHeader = "X-Prom-Select-Decoded-Bytes"

// SetPromParts selects the read-only Prometheus listener. Call it before
// Listen. The listener owns the reader and closes it after draining requests.
func (listener *CarbonserverListener) SetPromParts(reader *prompart.Reader) {
	listener.promParts = reader
	listener.updatePromRangeKey()
}

// SetPromQueryLimits binds the limit policy before the listener starts.
func (listener *CarbonserverListener) SetPromQueryLimits(policy promwire.QueryLimitPolicy) {
	listener.promQueryLimits = policy
}

// SetPromSelectMemoryBudget binds the shared budget before Listen.
func (listener *CarbonserverListener) SetPromSelectMemoryBudget(budget *selectmem.Budget) {
	listener.promSelectMemory = budget
}

// SetPromHistory mounts read-only history buckets for specific tenants. Call
// it before Listen. The listener closes the history after draining queries.
func (listener *CarbonserverListener) SetPromHistory(history *prompart.HistoryReader) {
	listener.promHistory = history
	listener.updatePromRangeKey()
}

// PromHistoryReady reports whether all mounted history tenants have published
// their first generation. It performs no bucket requests.
func (listener *CarbonserverListener) PromHistoryReady() error {
	return listener.promHistory.Ready()
}

func (listener *CarbonserverListener) promReady(w http.ResponseWriter, _ *http.Request) {
	if err := listener.PromHistoryReady(); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (listener *CarbonserverListener) updatePromRangeKey() {
	if !listener.hasPromSource() {
		listener.promRangeKey = nil
		listener.promRangePublicKey = ""
	} else if listener.promRangeKey == nil {
		_, key, err := ed25519.GenerateKey(nil)
		if err == nil {
			listener.promRangeKey = key
			listener.promRangePublicKey = hex.EncodeToString(key.Public().(ed25519.PublicKey))
		}
	}
}

func (listener *CarbonserverListener) hasPromSource() bool {
	return listener.promParts != nil || listener.promHistory != nil
}

type promReadSource interface {
	SelectWithLimits(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]prom.SelectSeries, error)
	SelectWithChunkBytes(context.Context, prom.SelectRequest, promwire.QueryLimits, int64) ([]prom.SelectSeries, int64, error)
	SelectPackedWithLimits(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]prom.SelectSeries, error)
	DiscoverLabels(context.Context, prom.SelectRequest, promwire.QueryLimits) ([]string, error)
	CardinalityLabels(context.Context, prom.SelectRequest, int64) ([]labels.Labels, error)
}

type promSourceChunkReader interface {
	SelectSourceChunks(context.Context, prom.SelectRequest, promwire.QueryLimits, int64) ([]prom.SelectChunkSeries, int64, error)
}

func (listener *CarbonserverListener) promSource(tenant string) promReadSource {
	if source, ok := listener.promHistory.CutoverReader(tenant, listener.promParts); ok {
		return source
	}
	if listener.promParts == nil || listener.promHistory.HasTenant(tenant) {
		return listener.promHistory
	}
	return listener.promParts
}

func (listener *CarbonserverListener) registerPromSelect(mux *http.ServeMux, sourceForTenant func(string) promReadSource) {
	handler := listener.withPromWriteTimeout(func(w http.ResponseWriter, r *http.Request) {
		listener.promSelectHandler(w, r, sourceForTenant)
	})
	for _, path := range []string{promSelectPath, promLabelsPath, promLabelValuesPath} {
		mux.HandleFunc(path, handler)
	}
}

func (listener *CarbonserverListener) promSelectHandler(w http.ResponseWriter, r *http.Request, sourceForTenant func(string) promReadSource) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	requestWriter := w
	if timed, ok := w.(*promWriteTimeoutWriter); ok {
		// Preserve net/http's oversized request handling on the original writer.
		requestWriter = timed.ResponseWriter
	}
	body, err := io.ReadAll(http.MaxBytesReader(requestWriter, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "invalid select request body", http.StatusBadRequest)
		return
	}
	isSelect := r.URL.Path == promSelectPath
	aggregateMode := r.Header.Get(prom.SelectAggregateHeader)
	optionalMode := isSelect && aggregateMode != "" && aggregateMode != prom.SelectAggregateMode
	req, err := promwire.DecodeSelectRequest(body)
	if err != nil && optionalMode {
		req, err = promwire.DecodeSelectOfferFallback(body)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if tenants := r.Header.Values("X-Scope-OrgID"); len(tenants) > 1 || len(tenants) == 1 && tenants[0] != req.Tenant {
		http.Error(w, "tenant header and select request disagree", http.StatusBadRequest)
		return
	}

	if r.URL.Path == promLabelValuesPath {
		if req.Label == "" {
			http.Error(w, "label required", http.StatusBadRequest)
			return
		}
		if !model.UTF8Validation.IsValidLabelName(req.Label) {
			http.Error(w, "invalid label name", http.StatusBadRequest)
			return
		}
	} else if req.Label != "" {
		http.Error(w, "unexpected label name", http.StatusBadRequest)
		return
	}

	if req.Mode != 0 && !isSelect {
		http.Error(w, "window selection requires the sample route", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if listener.requestTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, listener.requestTimeout)
		defer cancel()
	}
	inProcess, _ := ctx.Value(localSelectKey{}).(*localSelectResult)
	local := inProcess
	zstd := isSelect && acceptsSelectZstd(r.Header.Values("Accept-Encoding"))
	if !isSelect || zstd {
		local = nil
	}
	var series []prom.SelectSeries
	var chunkSeries []prom.SelectChunkSeries
	var spooled *selectSpool
	var responseChunkMode string
	var xorSourceSeries, retainedXOR, releaseRows bool
	var lease *selectmem.Lease
	var rangeResult *prom.RangeResult
	var aggregate *prom.AggregateResult
	var join prom.SelectJoinStats
	var values []string
	var version byte
	var cacheVersion string
	var maxChunkBytes, chunkBytes int64
	if values := r.Header.Values(prom.SelectChunkBytesHeader); len(values) != 0 {
		maxChunkBytes, err = strconv.ParseInt(values[0], 10, 64)
		if len(values) != 1 || err != nil || maxChunkBytes <= 0 || !isSelect || req.LabelsOnly || req.Mode != 0 || aggregateMode != "" {
			http.Error(w, "invalid source chunk byte limit", http.StatusBadRequest)
			return
		}
	}
	limits := listener.promQueryLimits.ForTenant(req.Tenant)
	if isSelect && !req.LabelsOnly && maxChunkBytes == 0 && limits.MaxFetchedChunks > 0 {
		ctx = prompart.WithHistoryChunkLimitIndex(ctx)
	}
	source := sourceForTenant(req.Tenant)
	if isSelect {
		if r.Header.Get("X-Prom-Select-Query-Engine") == "mimir" {
			// The strict evaluator applies Mimir's engine limits. Its fetched
			// series, chunks and bytes still use the owner accounting below.
			limits.MaxSamples = 0
		}
		chunkMode := r.Header.Get(prom.SelectChunksHeader)
		compressionBytes := selectCompressionBytes(r.Header.Values("Accept-Encoding"), zstd, local == nil)
		parts, imported := source.(*prompart.Reader)
		history, mounted := source.(*prompart.HistoryReader)
		joinHint := req.JoinPeer || len(req.JoinKeys) != 0
		ordinary := !req.LabelsOnly && req.Mode == 0 && aggregateMode == "" && req.Aggregate.Op == prom.AggregateNone && !joinHint
		offerChunks := chunkMode == prom.SelectSourceChunksMode && ordinary
		requestMetadata := r.Header.Get(prom.SelectMetadataHeader) == "chunks"
		xorSourceSeries = chunkMode == prom.SelectXORSourceSeriesMode && requestMetadata &&
			ordinary && inProcess == nil && (imported || mounted)
		xor := chunkMode == "xor" || xorSourceSeries
		// Native selection can include chunks whose windows contain no samples.
		sampleRemoteRead := local != nil && r.Header.Get(prom.SelectRemoteReadHeader) == "1"
		chunkMetadata := requestMetadata && !req.LabelsOnly &&
			(xorSourceSeries || !xor && (imported || sampleRemoteRead))
		req.KeepSourceSeries = chunkMetadata && req.Mode == 0
		groupedRange := !xor && listener.promRangeKey != nil && local != nil && mounted &&
			aggregateMode == prom.SelectRangePushdownMode && req.Aggregate.Op == prom.AggregateSum &&
			(req.Func == "rate" || req.Func == "increase") && prom.CanPushSelectRange(req) &&
			history.SupportsGroupedRange(req.Tenant, limits)
		rangePushdown := !xor && listener.promRangeKey != nil && limits == (promwire.QueryLimits{}) &&
			aggregateMode == prom.SelectRangePushdownMode &&
			(imported || req.Aggregate.Op == prom.AggregateNone) && prom.CanPushSelectRange(req)
		pack := local != nil && !xor && r.Header.Get(prom.SelectSamplesHeader) == "packed"
		run := func(ctx context.Context) error {
			var err error
			demand := imported && !xor && !req.LabelsOnly && req.Mode == 0 && limits == (promwire.QueryLimits{})
			if offerChunks {
				if reader, ok := source.(promSourceChunkReader); ok {
					chunkSeries, chunkBytes, err = reader.SelectSourceChunks(ctx, req, limits, maxChunkBytes)
					if errors.Is(err, prompart.ErrSelectSourceChunksDeclined) {
						err = nil
					}
				}
			}
			var encodedHistory bool
			acceptEncoded := local != nil && chunkMode == "" && !req.LabelsOnly && !joinHint &&
				r.Header.Get(prom.SelectSamplesHeader) == prom.SelectHistoryChunksMode
			encodedReader, _ := source.(interface {
				SelectEncodedHistory(context.Context, prom.SelectRequest, promwire.QueryLimits, int64) ([]prom.SelectSeries, int64, bool, error)
			})
			if acceptEncoded && req.Mode == 0 && aggregateMode == "" && req.Aggregate.Op == prom.AggregateNone && encodedReader != nil {
				series, chunkBytes, encodedHistory, err = encodedReader.SelectEncodedHistory(ctx, req, limits, maxChunkBytes)
			}
			switch {
			case chunkSeries != nil || encodedHistory || err != nil:
				// A successful offer or a query failure already supplied the result.
			case maxChunkBytes > 0:
				series, chunkBytes, err = source.SelectWithChunkBytes(ctx, req, limits, maxChunkBytes)
			case groupedRange:
				req.KeepSourceSeries = chunkMetadata
				series, rangeResult, encodedHistory, err = history.SelectGroupedRangeInProcess(ctx, req, limits, acceptEncoded)
			case rangePushdown:
				series, rangeResult, err = listener.selectPromRange(ctx, source, req, local == nil)
				if err == nil && local == nil && rangeResult != nil && req.Aggregate.Op != prom.AggregateNone {
					series, err = prompart.SelectRangeXOR(ctx, series)
				}
			case optionalMode:
				// A declined offer returns the ordinary fetch and its limits.
				req.Mode = 0
				req.RangeRateInfo = false
				req.KeepSourceSeries = chunkMetadata
				if acceptEncoded && aggregateMode == prom.SelectRangePushdownMode && encodedReader != nil {
					series, chunkBytes, encodedHistory, err = encodedReader.SelectEncodedHistory(ctx, req, limits, maxChunkBytes)
				}
				if !encodedHistory && err == nil {
					series, err = selectPromSamples(ctx, source, req, limits, pack)
				}
			case demand && !joinHint && aggregateMode == prom.SelectAggregateMode && req.Aggregate.Op != prom.AggregateNone:
				if local != nil {
					series, aggregate, err = parts.SelectAggregateInProcess(ctx, req)
				} else {
					series, aggregate, err = parts.SelectAggregate(ctx, req)
				}
				if errors.Is(err, prom.ErrAggregateDecline) {
					series, err = selectPromSamples(ctx, source, req, limits, pack)
				}
			case demand && req.KeepSourceSeries && joinHint && req.Aggregate.Op == prom.AggregateNone:
				series, err = selectPromSamples(ctx, source, req, limits, false)
				if err == nil {
					join, err = prompart.ApplyJoinKeys(ctx, req, series)
				}
			default:
				series, err = selectPromSamples(ctx, source, req, limits, pack)
			}
			if err != nil {
				return err
			}
			if chunkSeries != nil || encodedHistory {
				if err := reserveSelectEncoding(ctx, series, chunkSeries, local == nil, compressionBytes); err != nil {
					return err
				}
				if chunkSeries != nil {
					return promwire.ValidateSelectChunkEncoding(ctx, chunkSeries)
				}
				return nil
			}
			histograms := local != nil || r.Header.Get(prom.SelectHistogramsHeader) == "1"
			series, version, retainedXOR, err = preparePromSelect(ctx, series, xor, histograms, local == nil, compressionBytes)
			if err == nil && retainedXOR && lease != nil && local == nil {
				// The scalar response and any remaining source scratch
				// have gone out of scope. Only the XOR response is owned.
				if err := lease.Retain(ctx, selectXORResponseBytes(series)); err != nil {
					return err
				}
				err = reserveSelectEncoding(ctx, series, nil, true, compressionBytes)
			}
			return err
		}
		boundedOffer := aggregateMode == "" && req.Aggregate.Op == prom.AggregateNone
		boundedXOR := !xor || xorSourceSeries
		if listener.promSelectMemory != nil {
			// A file mount can use the same spool for an ordinary XOR
			// request or for an aggregate offer this reader declines.
			boundedOffer = boundedOffer || aggregateMode != "" && !rangePushdown && !groupedRange
			boundedXOR = boundedXOR || chunkMode == "xor" && ordinary
		}
		bounded := mounted && local == nil && boundedXOR && boundedOffer && history.FileBacked(req.Tenant)
		runBounded := func(ctx context.Context) error {
			var mode string
			if offerChunks || xor {
				mode = chunkMode
			}
			if optionalMode {
				req.Mode = 0
				req.RangeRateInfo = false
				req.KeepSourceSeries = chunkMetadata
			}
			var err error
			histograms := r.Header.Get(prom.SelectHistogramsHeader) == "1"
			spooled, chunkBytes, responseChunkMode, err = spoolHistorySelect(ctx, history, req, limits, maxChunkBytes,
				histograms, mode, compressionBytes)
			if errors.Is(err, errSelectXORSpoolDeclined) {
				spooled, chunkBytes, responseChunkMode, err = spoolHistorySelect(ctx, history, req, limits, maxChunkBytes,
					histograms, "", compressionBytes)
			}
			return err
		}

		defer func() {
			if spooled != nil {
				spooled.close()
			}
		}()
		if listener.promSelectMemory == nil {
			var release func()
			ctx, cacheVersion, release = promSelectCacheVersion(ctx, source, r.Header.Get(promCacheReadHeader), req.Tenant, req.End, limits)
			if release != nil {
				defer release()
			}
			if bounded {
				err = runBounded(ctx)
			}
			if !bounded || errors.Is(err, errSelectSpoolUnavailable) {
				err = run(ctx)
			}
		} else {
			// Native, cutover and actual range evaluation can hold
			// scratch that does not participate in the byte accounting.
			mode := selectmem.Shared
			if !mounted || groupedRange || rangePushdown {
				mode = selectmem.Unmetered
			}
			var release func()
			defer func() {
				if release != nil {
					release()
				}
				lease.Close()
			}()
			for {
				var attempt context.Context
				attempt, lease, err = listener.promSelectMemory.Acquire(ctx, mode)
				if err != nil {
					break
				}
				attempt, cacheVersion, release = promSelectCacheVersion(attempt, source, r.Header.Get(promCacheReadHeader), req.Tenant, req.End, limits)
				saved := req
				if bounded {
					err = runBounded(attempt)
				} else {
					err = run(attempt)
				}
				if err == nil {
					if spooled != nil && release != nil {
						release()
						release = nil
					}
					if local == nil && (mode != selectmem.Unmetered || retainedXOR) {
						lease.Finish()
						releaseRows = spooled == nil
					}
					if spooled != nil {
						listener.promSelectMemory.RecordStream()
					}
					break
				}
				if errors.Is(err, errSelectSpoolUnavailable) {
					bounded = false
				} else if mode != selectmem.Shared || !errors.Is(err, selectmem.ErrRetry) {
					break
				} else {
					mode = selectmem.Exclusive
				}
				if release != nil {
					release()
					release = nil
				}
				// Nothing has been published. Drop all materialized
				// state before reentering the admission queue.
				series, chunkSeries, aggregate, rangeResult = nil, nil, nil, nil
				req, join, version, chunkBytes = saved, prom.SelectJoinStats{}, 0, 0
				retainedXOR = false
				lease.Close()
				lease = nil
			}
		}
	} else {
		values, err = source.DiscoverLabels(ctx, req, limits)
	}
	if err == nil {
		err = ctx.Err()
	}
	var limitError *prom.LimitError
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "per-tenant limit exceeded: query_timeout (limit: request deadline)", http.StatusGatewayTimeout)
		return
	case errors.As(err, &limitError), errors.Is(err, prom.ErrInvalidSelect):
		var labelLimit *prompart.SourceLabelLimitError
		if errors.As(err, &labelLimit) {
			w.Header().Set("X-Prom-Label-Limit-Blocks", strings.Join(labelLimit.Blocks, " "))
		}
		var headLimit *prompart.HeadQueryLimitError
		if errors.As(err, &headLimit) {
			source := "head"
			if headLimit.BothSources {
				source = "head,store"
			}
			w.Header().Set("X-Prom-Select-Limit-Source", source)
		}
		var historyLimit *prompart.HistoryChunkLimitError
		if isSelect && errors.As(err, &historyLimit) {
			w.Header().Set("X-History-Rejected-Chunk-Series-Index", strconv.Itoa(historyLimit.SeriesIndex))
		}
		if local != nil {
			local.limit = limitError
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case errors.Is(err, promwire.ErrUnsupportedValue), errors.Is(err, promwire.ErrSelectFrameSize):
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	case err != nil:
		if inProcess != nil {
			var discovery mimirblocks.DiscoveryError
			if receiver, ok := w.(interface{ SetSelectHistoryError(error) }); ok && errors.As(err, &discovery) {
				receiver.SetSelectHistoryError(discovery)
			}
		}
		listener.logger.Error("Prometheus select failed", zap.Error(err))
		http.Error(w, "sealed Prometheus data unavailable", http.StatusInternalServerError)
		return
	}
	if spooled != nil {
		w.Header().Set(promSelectDecodedBytesHeader, strconv.FormatInt(spooled.decodedBytes, 10))
	}
	w.Header().Set("Content-Type", promwire.SelectContentType)
	if chunkSeries != nil {
		responseChunkMode = prom.SelectSourceChunksMode
	} else if xorSourceSeries && version == promwire.SelectXORVersion {
		responseChunkMode = prom.SelectXORSourceSeriesMode
	}
	if responseChunkMode != "" {
		w.Header().Set(prom.SelectChunksHeader, responseChunkMode)
	}
	if maxChunkBytes > 0 {
		w.Header().Set(prom.SelectChunkBytesHeader, strconv.FormatInt(chunkBytes, 10))
	}
	if cacheVersion != "" {
		w.Header().Set(promCacheVersionHeader, cacheVersion)
	}
	if isSelect {
		var capabilities [4]string
		tokens := capabilities[:0]
		if req.KeepSourceSeries {
			tokens = append(tokens, prom.SelectSourceSeriesCapability)
		}
		if listener.promRangeKey != nil {
			tokens = append(tokens, prom.SelectRangePushdownCapability)
			if listener.promParts != nil {
				tokens = append(tokens, prom.SelectRangeGroupsCapability)
			}
			tokens = append(tokens, prom.SelectRangeRateInfoCapability)
			w.Header().Set(prom.SelectRangePublicKeyHeader, listener.promRangePublicKey)
		}
		if len(tokens) != 0 {
			w.Header().Set(prom.SelectDemandCapabilitiesHeader, strings.Join(tokens, ", "))
		}
	}
	if aggregate != nil {
		w.Header().Set(prom.SelectAggregateHeader, "1")
		w.Header().Set(prom.SelectAggregateCountsHeader, strconv.FormatInt(aggregate.Series, 10)+" "+strconv.FormatInt(aggregate.Samples, 10))
	}
	if join.Peer {
		w.Header().Set(prom.SelectJoinPeerHeader, "1")
	}
	if join.MatchedTuples != 0 || join.SkippedSeries != 0 {
		w.Header().Set(prom.SelectJoinMatchedHeader, strconv.Itoa(join.MatchedTuples))
		w.Header().Set(prom.SelectJoinSkippedHeader, strconv.Itoa(join.SkippedSeries))
	}
	if join.SkippedSeries != 0 {
		w.Header().Set(prom.SelectJoinSourceSamplesHeader, strconv.FormatInt(join.SourceSamples, 10))
	}
	if rangeResult != nil {
		w.Header().Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
		if local == nil {
			w.Header().Set(prom.SelectAggregateCountsHeader, strconv.FormatInt(rangeResult.Series, 10)+" "+strconv.FormatInt(rangeResult.Samples, 10))
			w.Header().Set(prom.SelectRangeSignatureHeader, rangeResult.Signature)
			for _, name := range rangeResult.RateInfoNames {
				w.Header().Add(prom.SelectRangeRateInfoHeader, base64.RawURLEncoding.EncodeToString([]byte(name)))
			}
		}
	}
	if local != nil {
		local.response = &prom.SelectResponse{ChunkSeries: chunkSeries, Series: series, Range: rangeResult, Aggregate: aggregate, Join: join}
		w.WriteHeader(http.StatusOK)
		return
	}
	if isSelect {
		if zstd {
			w.Header().Add("Vary", "Accept-Encoding")
		}
		err = writePromSelectResponse(ctx, w, zstd, func(dst io.Writer) error {
			if spooled != nil {
				return spooled.writeResponse(ctx, dst, lease)
			}
			if chunkSeries != nil {
				if releaseRows {
					return promwire.WriteSelectChunkEncodingAndRelease(ctx, dst, chunkSeries, func(row prom.SelectChunkSeries) {
						lease.Release(selectChunkRowBytes(row))
					})
				}
				return promwire.WriteSelectChunkEncoding(ctx, dst, chunkSeries)
			}
			if releaseRows {
				return promwire.WriteSelectEncodingAndRelease(ctx, dst, series, version, func(row prom.SelectSeries) {
					lease.Release(selectSampleRowBytes(row))
				})
			}
			return promwire.WriteSelectEncoding(ctx, dst, series, version)
		})
	} else {
		err = promwire.WriteLabelResponse(ctx, w, values)
	}
	if err != nil {
		// Abort a partial response. A truncated series stream must never
		// masquerade as a successful select with fewer series.
		panic(http.ErrAbortHandler)
	}
}

func selectPromSamples(ctx context.Context, source promReadSource, req prom.SelectRequest, limits promwire.QueryLimits, pack bool) ([]prom.SelectSeries, error) {
	if pack {
		return source.SelectPackedWithLimits(ctx, req, limits)
	}
	return source.SelectWithLimits(ctx, req, limits)
}

// Decide the representation after the common reader has merged and charged
// the result. A declined XOR offer validates and uses the same scalar rows.
func preparePromSelect(ctx context.Context, rows []prom.SelectSeries, xor, histograms, wire bool, compressionBytes int64) ([]prom.SelectSeries, byte, bool, error) {
	if xor {
		packed, err := prompart.SelectXOR(ctx, rows)
		if err != nil {
			return nil, 0, false, err
		}
		if packed != nil {
			version, err := promwire.ValidateSelectEncoding(ctx, packed, false)
			if !errors.Is(err, promwire.ErrSelectFrameSize) {
				return packed, version, true, err
			}
			// The declined output is no longer retained. Labels and the
			// original scalar rows still belong to the response.
			n := int64(cap(packed)) * int64(unsafe.Sizeof(prom.SelectSeries{}))
			for _, row := range packed {
				n += int64(cap(row.XORChunks))
			}
			packed = nil
			selectmem.From(ctx).Release(n)
		}
	}
	if err := reserveSelectEncoding(ctx, rows, nil, wire, compressionBytes); err != nil {
		return nil, 0, false, err
	}
	version, err := promwire.ValidateSelectEncoding(ctx, rows, histograms)
	return rows, version, false, err
}

// The source counts and the caller's fallback both use the same raw fetch.
// A declined operation returns those rows through the ordinary sample codec.
func (listener *CarbonserverListener) selectPromRange(ctx context.Context, source promReadSource, req prom.SelectRequest, sign bool) ([]prom.SelectSeries, *prom.RangeResult, error) {
	if !sign {
		if reader, ok := source.(*prompart.Reader); ok {
			rows, result, handled, err := reader.SelectGroupedRangeInProcess(ctx, req)
			if handled {
				return rows, result, err
			}
		}
	}
	raw := req
	raw.Mode = 0
	raw.RangeRateInfo = false
	series, err := source.SelectWithLimits(ctx, raw, promwire.QueryLimits{})
	if err != nil {
		return nil, nil, err
	}
	evaluate := prom.EvaluateSelectRange
	if !sign {
		evaluate = prom.EvaluateSelectRangeInProcess
	}
	out, result, err := evaluate(ctx, req, series)
	if result == nil {
		return series, nil, err
	}
	if !sign {
		return out, result, err
	}
	result.Signature, err = prom.SignSelectRangeResult(ctx, req, out, *result, listener.promRangeKey)
	if errors.Is(err, prom.ErrSelectRangeSignature) {
		return series, nil, nil
	}
	return out, result, err
}
