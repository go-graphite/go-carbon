package ruler

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/golang/snappy"
)

type rulerWriteTickKey struct{}
type rulerWriteStampKey struct{}

type rulerWriteTick struct {
	stamp rulergen.Stamp
}

// The group evaluator runs rules sequentially. Batches from successive rule
// appenders share the same ordinal sequence, including stale marker writes.
func (t *rulerWriteTick) batchContext(ctx context.Context) context.Context {
	t.stamp.Batch++
	return context.WithValue(ctx, rulerWriteStampKey{}, t.stamp.String())
}

func (e *Evaluator) rulerWriteContext(ctx context.Context, w *worker, tick time.Time) (context.Context, error) {
	if !e.opts.WriteRulerGenerations {
		return ctx, nil
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, errors.New("rule writeback is missing its ownership deadline")
	}
	state := &rulerWriteTick{stamp: rulergen.Stamp{
		Group: sha256.Sum256([]byte(w.lease.Key)), Epoch: w.lease.Epoch,
		Tick: tick.UnixNano(), Expires: deadline.UnixNano(),
	}}
	if !w.activated {
		activation := context.WithValue(ctx, rulerWriteStampKey{}, state.stamp.String())
		if err := e.writer.send(activation, snappy.Encode(nil, nil)); err != nil {
			return nil, err
		}
		w.activated = true
	}
	return context.WithValue(ctx, rulerWriteTickKey{}, state), nil
}

type rulerWriteTransport struct {
	next http.RoundTripper
}

func (t rulerWriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	stamp, _ := req.Context().Value(rulerWriteStampKey{}).(string)
	req = req.Clone(req.Context())
	req.Header.Set(rulergen.Header, stamp)
	return t.next.RoundTrip(req)
}

func (t rulerWriteTransport) CloseIdleConnections() {
	if c, ok := t.next.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}
