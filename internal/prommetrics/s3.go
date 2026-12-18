package prommetrics

import (
	"context"
	"errors"
	"net/http"

	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type ObjectOperation string

const (
	Journal      ObjectOperation = "journal"
	JournalLease ObjectOperation = "journal_lease"
	SealUpload   ObjectOperation = "seal_upload"
	Refresh      ObjectOperation = "refresh"
	Reader       ObjectOperation = "reader"
)

type operationKey struct{}

// WithOperation attributes S3 requests made by a shared client to the
// operation that initiated them.
func WithOperation(ctx context.Context, op ObjectOperation) context.Context {
	return context.WithValue(ctx, operationKey{}, op)
}

// ReaderMetrics returns the collector only for reads outside a scoped workflow.
func (m *Owner) ReaderMetrics(ctx context.Context) *Owner {
	if _, scoped := ctx.Value(operationKey{}).(ObjectOperation); scoped {
		return nil
	}
	return m
}

func (m *Owner) EnableObject(op ObjectOperation) {
	for _, outcome := range []string{"error", "timeout", "canceled"} {
		m.objectFailures.WithLabelValues(string(op), outcome)
	}
}

func (m *Owner) FinishObject(op ObjectOperation, err error) {
	if m == nil {
		return
	}
	if err != nil {
		m.objectFailures.WithLabelValues(string(op), operationOutcome(err)).Inc()
		return
	}
	m.objectSuccess.WithLabelValues(string(op)).SetToCurrentTime()
}

func operationOutcome(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "error"
	}
}

// S3APIOption runs inside the SDK retry loop, at the transport boundary.
// Deserialization runs once per transport attempt and carries the raw HTTP
// status even when a conditional response is reconciled by the caller.
func (m *Owner) S3APIOption(defaultOp ObjectOperation) func(*middleware.Stack) error {
	m.EnableObject(defaultOp)
	return func(stack *middleware.Stack) error {
		return stack.Deserialize.Add(middleware.DeserializeMiddlewareFunc("PrometheusOwnerS3Attempt",
			func(ctx context.Context, in middleware.DeserializeInput, next middleware.DeserializeHandler) (middleware.DeserializeOutput, middleware.Metadata, error) {
				out, md, err := next.HandleDeserialize(ctx, in)
				op, ok := ctx.Value(operationKey{}).(ObjectOperation)
				if !ok {
					op = defaultOp
				}
				method := objectMethod(middleware.GetOperationName(ctx))
				outcome := operationOutcome(err)
				if response, ok := out.RawResponse.(*smithyhttp.Response); ok {
					switch response.StatusCode {
					case http.StatusNotFound:
						outcome = "not_found"
					case http.StatusConflict, http.StatusPreconditionFailed:
						outcome = "conflict"
					}
				}
				m.objectAttempts.WithLabelValues(string(op), method, outcome).Inc()
				return out, md, err
			}), middleware.Before)
	}
}

func objectMethod(operation string) string {
	switch operation {
	case "GetObject":
		return "get"
	case "HeadObject":
		return "head"
	case "ListObjectsV2":
		return "list"
	case "PutObject":
		return "put"
	case "DeleteObject", "DeleteObjects":
		return "delete"
	default:
		return "other"
	}
}

// ObserveRead records a terminal SDK result for reader calls. The other
// phases report completion after their higher-level validation.
func (m *Owner) ObserveRead(stack *middleware.Stack) error {
	return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("PrometheusOwnerS3Read",
		func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
			out, md, err := next.HandleInitialize(ctx, in)
			m.ReaderMetrics(ctx).FinishObject(Reader, err)
			return out, md, err
		}), middleware.Before)
}
