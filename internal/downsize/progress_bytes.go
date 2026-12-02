package downsize

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"sync"
	"time"
)

// Byte progress is observational only: it counts the X-Transfer-Bytes of
// committed batches (the bytes the --rate cap also counts) and never changes
// what is copied, how fast, or in which order.

const (
	// Each donor's bytes/name covers roughly its last GiB of batches, so one
	// odd batch cannot swing the estimate and a new donor is known at once.
	byteRatioWindow = float64(1 << 30)
	// Concurrent donors are mixed by names committed recently; a donor that
	// finished leaves the estimate within two minutes.
	byteRecentHalfLife = time.Minute
	byteDonorIdle      = 2 * time.Minute
	byteRateWindow     = 3 * time.Minute
)

type copyBytesKey struct{}

// withCopyBytes lets a controller observe batches committed by nested copies.
func withCopyBytes(ctx context.Context, observe func(source string, names int, bytes int64)) context.Context {
	return context.WithValue(ctx, copyBytesKey{}, observe)
}

func copyBytesObserver(ctx context.Context) func(string, int, int64) {
	observe, _ := ctx.Value(copyBytesKey{}).(func(string, int, int64))
	return observe
}

type donorBytes struct {
	bytes, names float64   // decayed sums over about byteRatioWindow bytes
	recent       float64   // names, decayed with byteRecentHalfLife
	at           time.Time // last batch
}

func (d *donorBytes) perName() float64 {
	if d.names <= 0 {
		return 0
	}
	return d.bytes / d.names
}

func (d *donorBytes) recentAt(now time.Time) float64 {
	return d.recent * math.Exp2(-now.Sub(d.at).Seconds()/byteRecentHalfLife.Seconds())
}

type byteSample struct {
	at    time.Time
	bytes int64
}

// byteProgress turns committed batch bytes into per-phase progress fields.
// bytes_done restarts at each begin (a phase or round), like done/total; a
// resume of the same phase continues from the count in the previous file.
type byteProgress struct {
	mu           sync.Mutex
	fresh        int64 // bytes committed by this process, all phases
	donors       map[string]*donorBytes
	last         string // donor of the latest batch
	phaseFresh   int64  // fresh at the last begin
	base         int64  // carried over from the previous process for this phase
	carry        bool   // the next snapshot may take the saved count
	samples      []byteSample
	saved        *progressSnapshot // previous progress file
	savedPerName float64           // previous bytes/name estimate, used until a live batch
}

// newByteProgress loads the previous snapshot at path, if any. A missing or
// older file without byte fields simply starts from zero.
func newByteProgress(path string) *byteProgress {
	b := &byteProgress{donors: map[string]*donorBytes{}}
	if path == "" {
		return b
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return b
	}
	var previous progressSnapshot
	if json.Unmarshal(data, &previous) == nil {
		b.saved = &previous
		b.savedPerName = previous.BytesPerName
		b.carry = true
	}
	return b
}

// begin starts a phase at the moment the controller switches, so batches
// committed before the next snapshot count for the new phase.
func (b *byteProgress) begin() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.phaseFresh, b.base, b.samples, b.carry = b.fresh, 0, nil, true
}

func (b *byteProgress) observe(source string, names int, bytes int64) {
	if b == nil || names <= 0 || bytes < 0 {
		return
	}
	b.observeAt(time.Now(), source, names, bytes)
}

func (b *byteProgress) observeAt(now time.Time, source string, names int, bytes int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.fresh += bytes
	d := b.donors[source]
	if d == nil {
		d = &donorBytes{at: now}
		b.donors[source] = d
	}
	keep := 1 - min(1, float64(bytes)/byteRatioWindow)
	d.bytes = d.bytes*keep + float64(bytes)
	d.names = d.names*keep + float64(names)
	d.recent = d.recentAt(now) + float64(names)
	d.at = now
	b.last = source
}

// perName mixes the bytes/name of donors that committed batches recently,
// weighted by their recent names. With no recent batch it uses the latest
// donor, then the estimate saved by the previous process. Caller holds mu.
func (b *byteProgress) perName(now time.Time) float64 {
	var sum, weight float64
	for _, d := range b.donors {
		if now.Sub(d.at) > byteDonorIdle || d.names <= 0 {
			continue
		}
		w := d.recentAt(now)
		sum += d.perName() * w
		weight += w
	}
	if weight > 0 {
		return sum / weight
	}
	if d := b.donors[b.last]; d != nil && d.names > 0 {
		return d.perName()
	}
	return b.savedPerName
}

// fill sets the byte fields of a snapshot whose phase, round, done and total
// are final. Only copy and fill phases transfer bytes; others get no estimate.
// Without begin calls (the copy command) one phase spans the whole run.
func (b *byteProgress) fill(p *progressSnapshot) {
	if b != nil {
		b.fillAt(time.Now(), p)
	}
}

func (b *byteProgress) fillAt(now time.Time, p *progressSnapshot) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// A resumed sync may pass other phases first, or begin its phase twice
	// while restoring; each begin of the saved phase and round takes its count.
	if b.carry {
		b.carry = false
		if s := b.saved; s != nil && s.Phase == p.Phase && s.Round == p.Round {
			b.base = max(0, s.BytesDone)
		}
	}
	phaseBytes := b.fresh - b.phaseFresh
	p.BytesDone = b.base + phaseBytes
	b.samples = append(b.samples, byteSample{now, phaseBytes})
	cutoff := now.Add(-byteRateWindow)
	for len(b.samples) > 1 && b.samples[1].at.Before(cutoff) {
		b.samples = b.samples[1:]
	}
	p.BytesPerSecond = 0
	if first := b.samples[0]; now.After(first.at) {
		p.BytesPerSecond = float64(phaseBytes-first.bytes) / now.Sub(first.at).Seconds()
	}
	p.BytesPerName = b.perName(now)
	p.BytesPerNameBySource = nil
	for source, d := range b.donors {
		if d.names > 0 {
			if p.BytesPerNameBySource == nil {
				p.BytesPerNameBySource = map[string]float64{}
			}
			p.BytesPerNameBySource[source] = d.perName()
		}
	}
	p.BytesLeftEstimate = -1
	// The phase label decides, so a store wait or a terminal status keeps it.
	if code, _ := progressPhase(progressSnapshot{Phase: p.Phase, Round: p.Round}); (code == 2 || code == 4) && p.Total > 0 && p.BytesPerName > 0 {
		p.BytesLeftEstimate = int64(float64(max(0, p.Total-p.Done)) * p.BytesPerName)
	}
}
