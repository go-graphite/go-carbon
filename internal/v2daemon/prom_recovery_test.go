package v2daemon

import (
	"bytes"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	testrequire "github.com/stretchr/testify/require"
)

func TestPrometheusRecoveryFirstAnswerAcrossArchivesAndSeals(t *testing.T) {
	ctx := t.Context()
	cfg := archiveTestConfig(t.TempDir())
	cfg.RetireJournal = true

	query := prom.SelectRequest{Tenant: "one", Start: archiveTestDay, End: archiveTestDay + 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
	answer := func(p *PrometheusStore) []byte {
		t.Helper()
		rows, err := p.Reader().Select(ctx, query)
		testrequire.NoError(t, err)
		testrequire.Len(t, rows, 1)
		testrequire.NotEmpty(t, rows[0].Samples)
		var out bytes.Buffer
		testrequire.NoError(t, prom.WriteSelectResponse(ctx, &out, rows))
		return out.Bytes()
	}

	const archives = promRecoveryLanes + 1
	const archived = 2 * archives
	const seals = archived + promRecoveryLanes + 1
	var before []byte
	var p *PrometheusStore
	for i := 1; i <= seals; i++ {
		p = openArchiveTest(t, cfg)
		archiveTestWrite(t, p, archiveTestDay+int64(i), math.Float64bits(float64(i)))
		if i == seals {
			before = answer(p)
		}
		closeArchiveTest(t, p)
	}

	for first := uint64(1); first <= archived; first += 2 {
		last := first + 1
		open := func(seq uint64) prompart.FloatSeal {
			t.Helper()
			view, err := prompart.OpenFloatSeal(ctx, filepath.Join(p.parts, promSequence("seal", seq)), p.id, seq, seq, p.indexed)
			testrequire.NoError(t, err)
			return view
		}
		inputs := []prompart.FloatSeal{open(first), open(last)}
		view, committed, err := prompart.PublishFloatArchive(ctx,
			filepath.Join(p.archive.dir, promSequence("archive", last)), p.id, first, last, inputs, p.indexed, nil)
		for _, input := range inputs {
			testrequire.NoError(t, input.Close())
		}
		testrequire.NoError(t, err)
		testrequire.True(t, committed)
		testrequire.NoError(t, view.Close())
	}

	cfg.Archive = nil
	p = openArchiveTest(t, cfg)
	testrequire.Equal(t, uint64(archived), p.archive.through)
	testrequire.Equal(t, uint64(seals), p.sealed)
	testrequire.Equal(t, before, answer(p))
	closeArchiveTest(t, p)
}

// spec: Recovery dispatches the first 4 jobs together with 4 execution threads even when all 4 jobs block.
func TestPerfPromRecoveryPoolBoundsAndDispatch(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	synctest.Test(t, func(t *testing.T) {
		pool := newPromRecoveryPool()
		defer pool.close()
		const jobs = 12
		release := make(chan struct{})
		admitted := make(chan int, jobs)
		done := make(chan struct{})
		go func() {
			pool.run(jobs, func(i int) {
				admitted <- i
				<-release
			})
			close(done)
		}()
		synctest.Wait()
		started := make([]int, len(admitted))
		for i := range started {
			started[i] = <-admitted
		}
		close(release)
		<-done
		slices.Sort(started)
		testrequire.Len(t, started, 4)
		for i, actual := range started {
			testrequire.Equal(t, i, actual)
		}
	})
}
