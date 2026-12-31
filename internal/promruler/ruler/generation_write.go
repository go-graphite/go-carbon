package ruler

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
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
	stamp, err := rulerStamp(ctx, w.lease, tick)
	if err != nil {
		return nil, err
	}
	if e.s3Ownership == nil && !w.activated {
		if err := e.sendActivation(ctx, stamp); err != nil {
			return nil, err
		}
		w.activated = true
	}
	return context.WithValue(ctx, rulerWriteTickKey{}, &rulerWriteTick{stamp: stamp}), nil
}

func rulerStamp(ctx context.Context, token rulelease.Token, tick time.Time) (rulergen.Stamp, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return rulergen.Stamp{}, errors.New("rule writeback is missing its ownership deadline")
	}
	return rulergen.Stamp{
		Group: sha256.Sum256([]byte(token.Key)), Epoch: token.Epoch,
		Tick: tick.UnixNano(), Expires: deadline.UnixNano(),
	}, nil
}

func (e *Evaluator) activateRulerWrite(ctx context.Context, token rulelease.Token, tick time.Time) error {
	stamp, err := rulerStamp(ctx, token, tick)
	if err != nil {
		return err
	}
	return e.sendActivation(ctx, stamp)
}

func (e *Evaluator) sendActivation(ctx context.Context, stamp rulergen.Stamp) error {
	activation := context.WithValue(ctx, rulerWriteStampKey{}, stamp.String())
	return e.writer.send(activation, snappy.Encode(nil, nil))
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
