package prom

import "errors"

// ErrWriteOwnerUnavailable reports that no durable writable owner could
// accept this request. The transport maps it to the native intake response.
var ErrWriteOwnerUnavailable = errors.New("durable Prometheus write owner unavailable")
