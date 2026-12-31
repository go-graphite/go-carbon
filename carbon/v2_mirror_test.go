package carbon

import (
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
)

func TestShadowMirrorSlowAndFailedOwnerKeepsClassicAccepting(t *testing.T) {
	const name = "fixture.shadow"
	for _, ownerFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "full", true: "failed"}[ownerFails], func(t *testing.T) {
			core := cache.New()
			m := newShadowMirror()
			core.SetAdmissionObserver(m.offer)
			entered := make(chan struct{})
			release := make(chan struct{})
			done := make(chan error, 1)
			bad := errors.New("owner unavailable")
			var seen []int64
			var once sync.Once
			go func() {
				done <- m.drain(func(batch []v2recv.Point) error {
					once.Do(func() {
						close(entered)
						<-release
					})
					if ownerFails {
						return bad
					}
					for _, p := range batch {
						seen = append(seen, p.Timestamp)
					}
					return nil
				}, nil)
			}()
			core.AddPoint([]byte(name), 1, 1)
			<-entered
			// A stalled writer cannot hold the classic cache shard or block
			// either a queue fill or admissions after it seals the mirror.
			for i := 2; i <= shadowQueuePoints+3; i++ {
				core.AddPoint([]byte(name), float64(i), int64(i))
			}
			close(release)
			err := <-done
			total := uint64(shadowQueuePoints + 3)
			if size := core.Size(); uint64(size) != total {
				t.Fatalf("classic has %d/%d admissions", size, total)
			}
			if got := m.committed.Load() + m.dropped.Load(); got != total {
				t.Fatalf("shadow accounted for %d/%d points", got, total)
			}
			if ownerFails {
				if !errors.Is(err, bad) || len(seen) != 0 || m.dropped.Load() != total {
					t.Fatalf("failed owner: err=%v committed=%d dropped=%d", err, len(seen), m.dropped.Load())
				}
				return
			}
			if err == nil || len(seen) != shadowQueuePoints+1 || m.dropped.Load() != 2 {
				t.Fatalf("full queue: err=%v committed=%d dropped=%d", err, len(seen), m.dropped.Load())
			}
			for i, stamp := range seen {
				if stamp != int64(i+1) {
					t.Fatalf("durable prefix first differs at %d: %v", i, stamp)
				}
			}
		})
	}
}

func TestShadowMirrorConcurrentAdmissions(t *testing.T) {
	m := newShadowMirror()
	var observed []v2recv.Point
	go func() {
		defer close(m.done)
		_ = m.drain(func(batch []v2recv.Point) error {
			observed = append(observed, batch...)
			return nil
		}, nil)
	}()
	names := []string{"fixture.a", "fixture.b", "fixture.c", "fixture.d"}
	var writers sync.WaitGroup
	for _, name := range names {
		writers.Go(func() {
			data := []points.Point{{Timestamp: 11, Value: 10}, {Timestamp: 12, Value: 20}}
			m.offer(name, data)
			clear(data)
		})
	}
	writers.Wait()
	m.seal()
	<-m.done
	var got []string
	for i := 0; i < len(observed); i += 2 {
		a, b := observed[i], observed[i+1]
		if a.Name != b.Name || a.Timestamp != 11 || b.Timestamp != 12 || a.Value != 10 || b.Value != 20 {
			t.Fatalf("changed or interleaved admissions: %v %v", a, b)
		}
		got = append(got, a.Name)
	}
	slices.Sort(got)
	if !slices.Equal(got, names) || m.dropped.Load() != 0 {
		t.Fatalf("observed names %v, drops %d", got, m.dropped.Load())
	}
}

func TestShadowMirrorConfigIsExplicit(t *testing.T) {
	cfg := NewConfig()
	for _, config := range []*v2Config{nil, {}, {MirrorWrites: "off", MirrorPath: "ignored"}} {
		cfg.V2 = config
		if err := validateV2Config(cfg); err != nil || cfg.mirrorPath() != "" {
			t.Fatalf("inactive config %+v: %v", config, err)
		}
	}
	cfg.V2 = &v2Config{MirrorWrites: "shadow", MirrorPath: t.TempDir()}
	if err := validateV2Config(cfg); err != nil || cfg.mirrorPath() == "" {
		t.Fatalf("valid shadow config: %v", err)
	}
	cfg.V2.GraphiteRead = true
	if err := validateV2Mirror(cfg); err == nil {
		t.Fatal("enabled native reads during shadow")
	}
}
