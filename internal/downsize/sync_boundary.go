package downsize

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

// A native boundary receipt can outlive its source view. Keep that receipt
// immutable, and resolve only its exact archive/timestamp against fresh state.
// A finite target point already satisfies target-wins coverage. Otherwise a
// later persisted coarse bucket establishes that this is historical rollup
// data, rather than the source's still-forming trailing bucket. An explicit
// donor retirement attestation can also establish finality for the trailing
// bucket of the copy window. Neither proof reconstructs the coarse value.
func (b *syncLiveBackend) repairWindowBoundary(ctx context.Context, c, retiredSource *nativeController, source, target, name string, copied syncRange, skip chunkstore.NativeWindowSkip) (bool, error) {
	if skip.Reason != "incomplete source boundary bucket" || skip.Archive <= 0 {
		return false, nil
	}
	names := []string{name}
	meta, err := b.SumDigest(ctx, source, names, 0, skip.Timestamp, skip.Timestamp+1)
	if err != nil {
		return false, err
	}
	archives := meta[name]
	if skip.Archive >= len(archives) {
		return false, nil
	}
	step := archives[skip.Archive].Step
	if step <= 0 || skip.Timestamp%step != 0 {
		return false, nil
	}
	covered := func() (bool, error) {
		got, e := b.SumDigest(ctx, target, names, step, skip.Timestamp, skip.Timestamp+1)
		if e != nil {
			return false, e
		}
		for _, a := range got[name] {
			if a.Step == step && a.Count == 1 {
				return true, nil
			}
		}
		return false, nil
	}
	if ok, e := covered(); ok || e != nil {
		return ok, e
	}
	// Target coverage requires no write, even for a recent bucket. Only a
	// missing point needs the conservative historical-source proof below.
	now := time.Now().Unix()
	bucketEnd := skip.Timestamp + step
	retired := retiredSource != nil && b.o.retiredDonorsAt <= copied.Until &&
		copied.From <= skip.Timestamp && skip.Timestamp < copied.Until && copied.Until < bucketEnd
	requiredUntil := bucketEnd + step
	if !retired && requiredUntil > now {
		return false, nil
	}
	window := chunkstore.NativeWindow{From: skip.Timestamp}
	controller := c
	if retired {
		controller = retiredSource
	}
	// Only retry this read after a vanished donor pin. Use a private fresh
	// controller: the original pin may still have concurrent borrowers, and
	// neither its range journal nor any completed per-name proof may be reset.
	var response *http.Response
	for attempt := 0; attempt < 2; attempt++ {
		id, err := controller.session(ctx, source)
		if err != nil {
			return false, err
		}
		controller.mu.Lock()
		pin := controller.sessions[source]
		controller.mu.Unlock()
		pin.mu.Lock()
		snapshot := pin.snapshotStartedAt
		pin.mu.Unlock()
		if snapshot.IsZero() {
			return false, fmt.Errorf("boundary export donor=%s name=%s: missing snapshot boundary", source, name)
		}
		if retired {
			if snapshot.Unix() < b.o.retiredDonorsAt {
				return false, nil
			}
			window.Until = bucketEnd
		} else {
			// Committed-window pins reject exports beyond their MVCC snapshot.
			window.Until = min(now, snapshot.Unix()) / step * step
			if requiredUntil > window.Until {
				return false, nil
			}
		}
		body, err := json.Marshal(struct {
			Session string
			Names   []string
			Window  *chunkstore.NativeWindow
		}{id, names, &window})
		if err != nil {
			return false, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, source+"/v1/native/export", bytes.NewReader(body))
		if err != nil {
			return false, err
		}
		req.Header.Set("Content-Type", "application/json")
		if token := os.Getenv(b.o.tokenEnv); token != "" {
			req.Header.Set("X-Buckyd-Authorization", token)
		}
		response, err = b.client.Do(req)
		if err != nil {
			return false, err
		}
		if response.StatusCode == http.StatusGone && attempt == 0 {
			response.Body.Close()
			next := &nativeController{mover: c.mover, committedWindow: controller.committedWindow, sessions: map[string]*nativeRemoteSession{}}
			defer next.release()
			controller = next
			continue
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
			return false, fmt.Errorf("boundary export: HTTP %d donor=%s name=%s: %s", response.StatusCode, source, name, strings.TrimSpace(string(body)))
		}
		break
	}
	stream, err := chunkstore.NewTransferStream(response.Body)
	if err != nil {
		return false, err
	}
	if stream.Count != 1 || stream.Window == nil || *stream.Window != window {
		return false, fmt.Errorf("boundary export scope mismatch")
	}
	record, err := stream.Next()
	if err != nil {
		return false, err
	}
	// Finish validates the stream checksum before any target mutation.
	if _, _, err := stream.Finish(); err != nil {
		return false, err
	}
	if record.Config.Name != name || record.NativeSkip != nil || !record.Continuation {
		return false, nil
	}
	snap, err := chunkstore.TransferSnapshot(ctx, record, &whisperio.ContinuationCodec{}, time.Now)
	if err != nil {
		return false, err
	}
	if skip.Archive >= len(snap.Archives) || int64(snap.Archives[skip.Archive].Retention.Step) != step {
		return false, nil
	}
	var point *chunkstore.Point
	later := false
	for _, p := range snap.Archives[skip.Archive].Points {
		if math.IsNaN(p.Value) || math.IsInf(p.Value, 0) {
			continue
		}
		if p.Timestamp == skip.Timestamp {
			v := p
			point = &v
		}
		if p.Timestamp > skip.Timestamp && p.Timestamp+step <= now {
			later = true
		}
	}
	if point == nil || !(retired || later) {
		return false, nil
	}
	for ai := range snap.Archives {
		snap.Archives[ai].Points = nil
	}
	snap.Archives[skip.Archive].Points = []chunkstore.Point{*point}
	output := policyMemory{}
	codec := &whisperio.ContinuationCodec{}
	if err := codec.RestoreArchives(ctx, output, snap, time.Now); err != nil {
		return false, err
	}
	got, err := codec.Snapshot(ctx, output, snap.Metadata, time.Now)
	if err != nil {
		return false, err
	}
	if err := chunkstore.EqualSnapshots(snap, got); err != nil {
		return false, err
	}
	record.Keys = nil
	record.WindowSkipped = nil
	record.PointDigest = ""
	record.Counts = nil
	if err := output.Visit(nil, func(k, v []byte) error {
		record.Keys = append(record.Keys, chunkstore.RelayoutKV{Key: bytes.Clone(k), Value: bytes.Clone(v)})
		return nil
	}); err != nil {
		return false, err
	}
	var wire bytes.Buffer
	if err := chunkstore.WriteTransfer2(&wire, []chunkstore.TransferMetric{record}); err != nil {
		return false, err
	}
	if retired {
		if err := b.health.wait(ctx); err != nil {
			return false, err
		}
		if err := b.o.rate.wait(ctx, int64(wire.Len())); err != nil {
			return false, err
		}
	}
	var proofs []chunkstore.TransferProof
	if _, err := b.m.requestOnce(ctx, target, "/v1/transfer/import", transferBody(wire.Bytes()), &proofs); err != nil {
		return false, err
	}
	var verified struct{ Verified int }
	if _, err := b.m.requestOnce(ctx, target, "/v1/transfer/verify", proofs, &verified); err != nil {
		return false, err
	}
	if verified.Verified != 1 {
		return false, fmt.Errorf("boundary proof count mismatch")
	}
	ok, err := covered()
	if ok && err == nil {
		event("sync_window_boundary_repaired", map[string]any{"metric": name, "timestamp": skip.Timestamp, "step": step, "target_wins": true, "retired_donor": retired})
	}
	return ok, err
}
