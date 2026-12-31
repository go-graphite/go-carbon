package prometheus

import (
	"errors"
	"io"
	"net/http"
)

var errInflightRequestBytes = errors.New("in-flight request byte budget exhausted")

var errInflightRequestBytesReply = errors.New("the write request has been rejected because the distributor exceeded the allowed total size in bytes of inflight push requests (err-mimir-distributor-max-inflight-push-requests-bytes). To adjust the related limit, configure -distributor.instance-limits.max-inflight-push-requests-bytes, or contact your service administrator.")

// requestBodyBytes owns the wire and decompressed byte reservations for one
// request. The receiver's shared total covers both remote-write and OTLP.
type requestBodyBytes struct {
	receiver *Receiver
	held     int64
	exceeded bool
}

func (rcv *Receiver) reserveRequestBody(contentLength int64) (*requestBodyBytes, bool) {
	if rcv.maxInflightRequestBytes == 0 {
		return nil, true
	}
	body := &requestBodyBytes{receiver: rcv}
	if !body.reserve(max(contentLength, 0)) {
		return nil, false
	}
	return body, true
}

func (b *requestBodyBytes) reserve(size int64) bool {
	if b == nil || size == 0 {
		return true
	}
	rcv := b.receiver
	for {
		current := rcv.inflightRequestBytes.Load()
		if size > rcv.maxInflightRequestBytes-current {
			b.exceeded = true
			return false
		}
		if rcv.inflightRequestBytes.CompareAndSwap(current, current+size) {
			b.held += size
			return true
		}
	}
}

func (b *requestBodyBytes) release() {
	if b != nil && b.held != 0 {
		b.receiver.inflightRequestBytes.Add(-b.held)
	}
}

// reader accounts for bodies without Content-Length and streaming decompression.
// Prepaid bytes were already reserved from the Content-Length.
func (b *requestBodyBytes) reader(r io.Reader, prepaid int64) io.Reader {
	if b == nil {
		return r
	}
	return &requestBodyReader{Reader: r, budget: b, prepaid: prepaid}
}

type requestBodyReader struct {
	io.Reader
	budget  *requestBodyBytes
	prepaid int64
}

func (r *requestBodyReader) Read(p []byte) (int, error) {
	if r.budget.exceeded {
		return 0, errInflightRequestBytes
	}
	n, err := r.Reader.Read(p)
	prepaid := min(int64(n), r.prepaid)
	r.prepaid -= prepaid
	if !r.budget.reserve(int64(n) - prepaid) {
		return 0, errInflightRequestBytes
	}
	return n, err
}

func (rcv *Receiver) inflightBytesRejection(w http.ResponseWriter, r *http.Request) error {
	rcv.metrics.RejectInflightRequestBytes()
	w.Header().Set("Retry-After", retryAfter(r.Header.Get("Retry-Attempt")))
	return errInflightRequestBytesReply
}
