package carbon

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
	"github.com/lomik/zapwriter"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

func (cfg *Config) mirrorPath() string {
	if cfg.V2 != nil && cfg.V2.MirrorWrites == "shadow" {
		return cfg.V2.MirrorPath
	}
	return ""
}

func validateV2Mirror(cfg *Config) error {
	if cfg.V2 == nil {
		return nil
	}
	switch cfg.V2.MirrorWrites {
	case "", "off":
		return nil
	case "shadow":
	default:
		return fmt.Errorf("unknown v2.mirror-writes mode %q", cfg.V2.MirrorWrites)
	}
	switch {
	case !filepath.IsAbs(cfg.V2.MirrorPath):
		return errors.New("v2.mirror-path must be absolute")
	case cfg.V2.GraphiteRead || cfg.PrometheusReadOnly():
		return errors.New("v2.mirror-writes shadow requires classic reads")
	case !cfg.Whisper.Enabled || cfg.Whisper.StorageBackend != "files":
		return errors.New("v2.mirror-writes shadow requires classic Whisper files")
	case filepath.Clean(cfg.V2.MirrorPath) == filepath.Clean(cfg.Whisper.DataDir):
		return errors.New("v2.mirror-path must be separate from whisper.data-dir")
	}
	return nil
}

const (
	shadowQueuePoints = 8192
	shadowLost        = uint64(1 << 62)
	shadowClosed      = uint64(1 << 63)
	shadowIndex       = shadowLost - 1
)

type shadowSlot struct {
	ready atomic.Bool
	point v2recv.Point
}

type shadowMirror struct {
	// Producers reserve a contiguous range in tail, then publish its slots.
	// Only the consumer moves head. The seal shares tail's CAS: even a
	// concurrent producer cannot reserve past the first missing admission.
	tail atomic.Uint64
	head atomic.Uint64
	ring [shadowQueuePoints]shadowSlot
	wake chan struct{}
	done chan struct{}

	native     atomic.Pointer[v2core.WriterObservation]
	committed  atomic.Uint64
	dropped    atomic.Uint64
	registered bool
}

func newShadowMirror() *shadowMirror {
	return &shadowMirror{wake: make(chan struct{}, 1), done: make(chan struct{})}
}

func (m *shadowMirror) notify() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *shadowMirror) offer(name string, data []points.Point) {
	if len(data) == 0 {
		return
	}
	count := uint64(len(data))
	for {
		tail := m.tail.Load()
		if tail&shadowClosed != 0 {
			m.dropped.Add(count)
			return
		}
		if count > shadowQueuePoints || tail-m.head.Load()+count > shadowQueuePoints {
			if m.tail.CompareAndSwap(tail, tail|shadowClosed|shadowLost) {
				m.dropped.Add(count)
				m.notify()
				return
			}
			continue
		}
		if !m.tail.CompareAndSwap(tail, tail+count) {
			continue
		}
		// Copy the borrowed name and points. Publishing the first slot last
		// makes the full cache admission available before consumption begins.
		name = strings.Clone(name)
		for j := len(data) - 1; j >= 0; j-- {
			slot := &m.ring[(tail+uint64(j))%shadowQueuePoints]
			slot.point = v2recv.Point{Name: name, Point: data[j]}
			slot.ready.Store(true)
		}
		m.notify()
		return
	}
}

func (m *shadowMirror) seal() {
	m.tail.Or(shadowClosed)
	m.notify()
}

func (m *shadowMirror) drain(apply func([]v2recv.Point) error, failure error) error {
	if failure != nil {
		m.seal()
	}
	batch := make([]v2recv.Point, 0, v2daemon.MirrorBatchPoints)
	head := m.head.Load()
	for {
		tail := m.tail.Load()
		for head < tail&shadowIndex && len(batch) < cap(batch) {
			slot := &m.ring[head%shadowQueuePoints]
			if !slot.ready.Load() {
				break
			}
			batch = append(batch, slot.point)
			slot.point = v2recv.Point{}
			slot.ready.Store(false)
			head++
		}
		if len(batch) == 0 {
			if tail&shadowClosed != 0 && head == tail&shadowIndex {
				if failure == nil && tail&shadowLost != 0 {
					failure = errors.New("classic shadow queue filled")
				}
				return failure
			}
			<-m.wake
			continue
		}
		m.head.Store(head)
		if failure == nil {
			failure = apply(batch)
			if failure != nil {
				m.seal()
			}
		}
		if failure != nil {
			m.dropped.Add(uint64(len(batch)))
		} else {
			m.committed.Add(uint64(len(batch)))
		}
		clear(batch)
		batch = batch[:0]
	}
}

func (m *shadowMirror) run(path string) {
	defer close(m.done)
	logger := zapwriter.Logger("v2-shadow")
	native, err := v2daemon.OpenMirror(context.Background(), path)
	if err != nil {
		_ = m.drain(nil, err)
		logger.Warn("classic shadow unavailable", zap.Error(err))
		return
	}
	m.native.Store(native.Observation())
	err = m.drain(native.Apply, native.ClaimLive())
	if err = errors.Join(err, native.Close()); err != nil {
		logger.Warn("classic shadow stopped", zap.Error(err))
	}
}

func (m *shadowMirror) observation() v2core.Observation {
	if owner := m.native.Load(); owner != nil {
		return owner.Snapshot()
	}
	return v2core.Observation{}
}

func (m *shadowMirror) Describe(ch chan<- *prometheus.Desc) {
	ch <- shadowCommittedDesc
	ch <- shadowDroppedDesc
}

var (
	shadowCommittedDesc = prometheus.NewDesc("v2_shadow_committed_points_total", "Classic admissions committed to the native shadow.", nil, nil)
	shadowDroppedDesc   = prometheus.NewDesc("v2_shadow_dropped_points_total", "Classic admissions omitted from the native shadow.", nil, nil)
)

func (m *shadowMirror) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.MustNewConstMetric(shadowCommittedDesc, prometheus.CounterValue, float64(m.committed.Load()))
	ch <- prometheus.MustNewConstMetric(shadowDroppedDesc, prometheus.CounterValue, float64(m.dropped.Load()))
}

func (app *App) stopV2Mirror() {
	m := app.v2Mirror
	m.seal()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-m.done:
	case <-timer.C:
		zapwriter.Logger("v2-shadow").Warn("classic shadow drain timed out")
	}
	if m.registered {
		app.PromRegisterer.Unregister(m)
	}
	app.v2Mirror = nil
}
