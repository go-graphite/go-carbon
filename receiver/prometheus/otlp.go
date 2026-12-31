package prometheus

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

const (
	otlpProtobuf = "application/x-protobuf"
	otlpJSON     = "application/json"

	defaultMaxOTLPMessageSize = 100 << 20
)

// OTLPOptions configures the optional OTLP/HTTP metrics endpoint.
type OTLPOptions struct {
	Enabled                              bool     `toml:"enabled"`
	TranslationStrategy                  string   `toml:"translation-strategy,omitempty"`
	PromoteResourceAttributes            []string `toml:"promote-resource-attributes,omitempty"`
	KeepIdentifyingResourceAttributes    bool     `toml:"keep-identifying-resource-attributes,omitempty"`
	PromoteScopeMetadata                 bool     `toml:"promote-scope-metadata,omitempty"`
	AllowDeltaTemporality                bool     `toml:"allow-delta-temporality,omitempty"`
	CreatedTimestampZeroIngestionEnabled bool     `toml:"created-timestamp-zero-ingestion-enabled,omitempty"`
}

type otlpSettings struct {
	prometheusremotewrite.Settings
	createdTimestampZero bool
	decodeGauges         bool
	gaugeResourceLabels  map[string]struct{}
	maxSize              int64
}

func (o OTLPOptions) settings(maxMessageSize uint32) (otlpSettings, error) {
	strategy := otlptranslator.TranslationStrategyOption(o.TranslationStrategy)
	if strategy == "" {
		strategy = otlptranslator.UnderscoreEscapingWithoutSuffixes
	}
	switch strategy {
	case otlptranslator.UnderscoreEscapingWithSuffixes,
		otlptranslator.UnderscoreEscapingWithoutSuffixes,
		otlptranslator.NoUTF8EscapingWithSuffixes,
		otlptranslator.NoTranslation:
	default:
		return otlpSettings{}, fmt.Errorf("unknown OTLP translation strategy %q", strategy)
	}

	maxSize := int64(maxMessageSize)
	if maxSize == 0 {
		maxSize = defaultMaxOTLPMessageSize
	}
	gaugeResourceLabels := make(map[string]struct{}, len(o.PromoteResourceAttributes))
	for _, name := range o.PromoteResourceAttributes {
		gaugeResourceLabels[name] = struct{}{}
	}
	return otlpSettings{
		Settings: prometheusremotewrite.Settings{
			AddMetricSuffixes:                    strategy.ShouldAddSuffixes(),
			AllowUTF8:                            !strategy.ShouldEscape(),
			PromoteResourceAttributes:            prometheusremotewrite.NewPromoteResourceAttributes(config.OTLPConfig{PromoteResourceAttributes: o.PromoteResourceAttributes}),
			KeepIdentifyingResourceAttributes:    o.KeepIdentifyingResourceAttributes,
			PromoteScopeMetadata:                 o.PromoteScopeMetadata,
			AllowDeltaTemporality:                o.AllowDeltaTemporality,
			LabelNameUnderscoreSanitization:      true,
			LabelNamePreserveMultipleUnderscores: true,
		},
		createdTimestampZero: o.CreatedTimestampZeroIngestionEnabled,
		decodeGauges:         !o.PromoteScopeMetadata,
		gaugeResourceLabels:  gaugeResourceLabels,
		maxSize:              maxSize,
	}, nil
}

func (rcv *Receiver) otlpHandler(settings otlpSettings, sink typedSink) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rcv.serveOTLP(w, r, settings, sink)
	}
}

func (rcv *Receiver) serveOTLP(w http.ResponseWriter, r *http.Request, settings otlpSettings, sink typedSink) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	contentType := r.Header.Get("Content-Type")
	fail := func(status int, code codes.Code, err error) {
		if status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		writeOTLPError(w, contentType, status, code, err)
	}

	rcv.mu.RLock()
	defer rcv.mu.RUnlock()
	unavailable := func() {
		fail(http.StatusServiceUnavailable, codes.Unavailable, errors.New("durable write unavailable"))
	}
	if rcv.stopped {
		unavailable()
		return
	}
	tenant, status, err := rcv.writeTenant(r)
	if err != nil {
		if status == http.StatusInternalServerError {
			tenants := make(map[string]struct{})
			for id := range strings.SplitSeq(r.Header.Get(rcv.header), "|") {
				tenants[id] = struct{}{}
			}
			status = http.StatusUnprocessableEntity
			err = fmt.Errorf("too many tenant IDs present in the request. max: 1 actual: %d", len(tenants))
		}
		http.Error(w, err.Error(), status)
		return
	}
	if rcv.requiresWriteToken(tenant) && !rcv.authorized(tenant, r.Header.Values("Authorization")) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "invalid bearer token", http.StatusUnauthorized)
		return
	}

	encoding := r.Header.Get("Content-Encoding")
	switch encoding {
	case "", "gzip", "lz4", "zstd":
	default:
		fail(http.StatusUnsupportedMediaType, codes.Code(http.StatusUnsupportedMediaType),
			fmt.Errorf("unsupported compression: %s. Only \"gzip\", \"lz4\", \"zstd\", or no compression supported", encoding))
		return
	}
	if contentType != otlpProtobuf && contentType != otlpJSON {
		fail(http.StatusUnsupportedMediaType, codes.Code(http.StatusUnsupportedMediaType),
			fmt.Errorf("unsupported content type: %s, supported: [%s, %s]", contentType, otlpJSON, otlpProtobuf))
		return
	}
	if r.ContentLength > settings.maxSize {
		fail(http.StatusRequestEntityTooLarge, codes.Code(http.StatusRequestEntityTooLarge), otlpSizeError(r.ContentLength, settings.maxSize))
		return
	}
	select {
	case rcv.requests <- struct{}{}:
		defer func() { <-rcv.requests }()
	default:
		writeOTLPError(w, contentType, http.StatusServiceUnavailable, codes.Internal, rcv.inflightRequestsRejection(w, r))
		return
	}

	rejectBytes := func() {
		writeOTLPError(w, contentType, http.StatusServiceUnavailable, codes.Internal, rcv.inflightBytesRejection(w, r))
	}
	bodyBytes, ok := rcv.reserveRequestBody(r.ContentLength)
	if !ok {
		rejectBytes()
		return
	}
	defer bodyBytes.release()

	body, err := readOTLPBody(w, r, contentType, encoding, settings.maxSize, bodyBytes)
	if bodyBytes != nil && bodyBytes.exceeded {
		rejectBytes()
		return
	}
	if err != nil {
		var sizeErr *http.MaxBytesError
		if errors.As(err, &sizeErr) {
			fail(http.StatusRequestEntityTooLarge, codes.Code(http.StatusRequestEntityTooLarge), otlpSizeError(r.ContentLength, settings.maxSize))
		} else {
			fail(http.StatusBadRequest, codes.Code(http.StatusBadRequest), err)
		}
		return
	}
	ctx := r.Context()
	app, conversionErr, parseErr := decodeOTLP(ctx, body, contentType, settings, rcv.exemplars)
	if parseErr != nil {
		fail(http.StatusBadRequest, codes.Code(http.StatusBadRequest), parseErr)
		return
	}
	if ctx.Err() != nil {
		fail(499, codes.Canceled, errors.New("push request context canceled"))
		return
	}

	collector := newWriteCollector(tenant, rcv.now(), rcv.maxLabels, settings.AllowUTF8, nil)
	collector.metrics, collector.route = rcv.metrics, prommetrics.OTLP
	aux := app.collect(&collector)
	var rejected error
	if len(collector.batch) != 0 || !aux.Empty() {
		rejected, err = sink.AppendPrometheusTyped(ctx, tenant, collector.batch, aux, collector.now)
		if err != nil {
			if errors.Is(err, prom.ErrWriteOwnerUnavailable) {
				w.Header().Set("Retry-After", retryAfter(r.Header.Get("Retry-Attempt")))
				writeOTLPError(w, contentType, http.StatusServiceUnavailable, codes.Internal, errors.New(writeOwnerUnavailable))
			} else {
				unavailable()
			}
			return
		}
	}
	switch {
	case collector.rejected != nil:
		fail(http.StatusBadRequest, codes.InvalidArgument, collector.rejected)
	case rejected != nil:
		writeOTLPPartial(w, contentType, rejected)
		rcv.metrics.PartialSuccess()
	case conversionErr != nil:
		message := otlpConversionMessage(conversionErr)
		fail(http.StatusBadRequest, codes.Code(http.StatusBadRequest), errors.New(message))
	default:
		var body []byte
		if contentType == otlpJSON {
			body = []byte("{}")
		}
		writeOTLPResponse(w, contentType, http.StatusOK, body)
	}
}

func decodeOTLP(ctx context.Context, body []byte, contentType string, settings otlpSettings, exemplars bool) (otlpAppender, error, error) {
	if contentType == otlpProtobuf && settings.decodeGauges {
		if app, ok := decodeOTLPGauges(ctx, body, settings); ok {
			return app, nil, nil
		}
	}
	request := pmetricotlp.NewExportRequest()
	var err error
	if contentType == otlpJSON {
		err = request.UnmarshalJSON(body)
	} else {
		err = request.UnmarshalProto(body)
	}
	if err != nil {
		return otlpAppender{}, nil, err
	}
	app := otlpAppender{
		byLabels:   make(map[string]int),
		keepStarts: settings.createdTimestampZero,
		exemplars:  exemplars,
	}
	_, conversionErr := prometheusremotewrite.NewPrometheusConverter(&app).FromMetrics(ctx, request.Metrics(), settings.Settings)
	return app, conversionErr, nil
}

func otlpConversionMessage(err error) string {
	// Mimir's converter concatenates individual conversion errors with "; ".
	var messages []string
	var collect func(error)
	collect = func(err error) {
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			for _, e := range joined.Unwrap() {
				collect(e)
			}
			return
		}
		messages = append(messages, err.Error())
	}
	collect(err)
	message := strings.Join(messages, "; ")
	return "otlp parse error: " + message[:min(len(message), 1024)]
}

func writeOTLPPartial(w http.ResponseWriter, contentType string, err error) {
	message := strings.ToValidUTF8(err.Error(), "\uFFFD")
	var body []byte
	if contentType == otlpJSON {
		body, _ = json.Marshal(otlpPartialResponse{Partial: otlpPartial{Message: message}})
	} else {
		response := pmetricotlp.NewExportResponse()
		response.PartialSuccess().SetErrorMessage(message)
		body, _ = response.MarshalProto()
	}
	writeOTLPResponse(w, contentType, http.StatusOK, body)
}

type otlpPartialResponse struct {
	Partial otlpPartial `json:"partial_success"`
}

type otlpPartial struct {
	Message string `json:"error_message"`
}

func otlpSizeError(contentLength, limit int64) error {
	size := ""
	if contentLength > limit {
		size = fmt.Sprintf(" of %d bytes (uncompressed)", contentLength)
	}
	return fmt.Errorf("the incoming OTLP request has been rejected because its message size%s is larger than the allowed limit of %d bytes (err-mimir-distributor-max-otlp-request-size). To adjust the related limit, configure -distributor.max-otlp-request-size, or contact your service administrator.", size, limit)
}

func readOTLPBody(w http.ResponseWriter, r *http.Request, contentType, encoding string, limit int64, bodyBytes *requestBodyBytes) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	reader := bodyBytes.reader(http.MaxBytesReader(w, r.Body, limit), max(r.ContentLength, 0))
	switch encoding {
	case "gzip":
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, fmt.Errorf("create gzip reader: %w", err)
		}
		defer gz.Close()
		reader = gz
	case "lz4":
		decoder := lz4.NewReader(&firstLZ4Frame{src: bufio.NewReaderSize(reader, 16)})
		// Release the current block even when the decoded limit stops the read.
		defer decoder.Reset(nil)
		reader = decoder
	case "zstd":
		decoder, err := zstd.NewReader(reader, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(max(limit, 8<<20))))
		if err != nil {
			return nil, err
		}
		defer decoder.Close()
		reader = decoder
	}
	if encoding != "" {
		reader = bodyBytes.reader(reader, 0)
	}
	reader = io.LimitReader(reader, limit+1)
	var body []byte
	var err error
	if encoding == "" && r.ContentLength >= 32<<10 && r.ContentLength <= 1<<20 {
		// Size the buffer once for typical uncompressed batches. Bound the
		// eager allocation and still read to EOF to preserve errors and limits.
		var buf bytes.Buffer
		buf.Grow(int(r.ContentLength) + bytes.MinRead)
		_, err = buf.ReadFrom(reader)
		body = buf.Bytes()
	} else {
		body, err = io.ReadAll(reader)
	}
	if int64(len(body)) > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	if err != nil {
		switch encoding {
		case "gzip", "lz4", "zstd":
			if contentType == otlpProtobuf {
				err = fmt.Errorf("decompress %s: %w", encoding, err)
			} else {
				err = fmt.Errorf("read write request: %w", err)
			}
		}
	}
	return body, err
}

func writeOTLPError(w http.ResponseWriter, contentType string, httpCode int, code codes.Code, err error) {
	st := &statuspb.Status{Code: int32(code), Message: strings.ToValidUTF8(err.Error(), "\uFFFD")}
	var body []byte
	if contentType == otlpJSON {
		body, _ = json.Marshal(st)
	} else {
		contentType = otlpProtobuf
		body, _ = proto.Marshal(st)
	}
	writeOTLPResponse(w, contentType, httpCode, body)
}

func writeOTLPResponse(w http.ResponseWriter, contentType string, httpCode int, body []byte) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(httpCode)
	if len(body) != 0 {
		w.Write(body)
	}
}
