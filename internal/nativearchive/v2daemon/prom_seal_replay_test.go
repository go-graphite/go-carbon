package v2daemon

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	testrequire "github.com/stretchr/testify/require"
)

func TestPrometheusRecoverySealsPublishedHeads(t *testing.T) {
	ctx := t.Context()
	cfg := PrometheusConfig{
		Path: t.TempDir(), SealInterval: time.Hour, OutOfOrderWindow: time.Minute,
		Reader: prompart.ReaderOptions{BlocksCacheBytes: 1 << 20},
	}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(ctx, cfg)
		testrequire.NoError(t, err)
		t.Cleanup(func() { testrequire.NoError(t, p.Close()) })
		return p
	}
	p := open()
	const tenant = "tenant"
	name := prom.Name(tenant, []prom.Label{{Name: "__name__", Value: "metric"}, {Name: "label", Value: "a.%/#"}})
	write := func(ts int64) {
		t.Helper()
		reject, err := p.AppendPrometheus(ctx, tenant, []prom.WriteSeries{{
			Name: name, Data: []points.Point{{Timestamp: ts, Value: float64(ts)}},
		}})
		testrequire.NoError(t, err)
		testrequire.NoError(t, reject)
	}
	write(1000)
	write(999)
	testrequire.NoError(t, p.Close())
	// Keep the durable request groups and simulate a restart before any seal.
	testrequire.NoError(t, os.RemoveAll(p.parts))
	testrequire.NoError(t, os.RemoveAll(p.checkpoints))
	p = open()
	testrequire.Equal(t, 2, p.pendingBlocks)
	write(1001)
	testrequire.Equal(t, 3, p.pendingBlocks)

	reference := t.TempDir()
	wantPart, wantIndex := filepath.Join(reference, "seal"), filepath.Join(reference, "index")
	head, _, err := prompart.PrepareFloatHead(p.pending)
	testrequire.NoError(t, err)
	seal, err := prompart.PublishFloatSeal(ctx, wantPart, p.id, 1, 3, p.reader.WithFloatSealLabelBounds(head), true)
	testrequire.NoError(t, err)
	legacy := prompart.NewFloatReader(cfg.Reader)
	t.Cleanup(func() { testrequire.NoError(t, legacy.Close()) })
	legacy.InstallFloatSeal(seal, 0)
	testrequire.NoError(t, os.Mkdir(wantIndex, 0700))
	testrequire.NoError(t, prompart.WriteFloatSealIndexes(ctx, wantIndex, seal, false))
	testrequire.NoError(t, p.Close())

	check := func(want, got string) {
		t.Helper()
		expected, actual := os.DirFS(want), os.DirFS(got)
		testrequire.NoError(t, fs.WalkDir(expected, ".", func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			old, err := fs.ReadFile(expected, path)
			testrequire.NoError(t, err)
			now, err := fs.ReadFile(actual, path)
			testrequire.NoError(t, err)
			testrequire.Equal(t, old, now, "%s", path)
			return nil
		}))
	}
	check(wantPart, filepath.Join(p.parts, promSequence("seal", 3)))
	check(wantIndex, p.checkpointDir(3))
	p = open()
	read := func(reader *prompart.Reader) []byte {
		t.Helper()
		rows, err := reader.Select(ctx, prom.SelectRequest{Tenant: tenant, Start: 0, End: 1001})
		testrequire.NoError(t, err)
		testrequire.Len(t, rows, 1)
		testrequire.Len(t, rows[0].Samples, 3)
		var data bytes.Buffer
		testrequire.NoError(t, prom.WriteSelectResponse(ctx, &data, rows))
		return data.Bytes()
	}
	testrequire.Equal(t, read(legacy), read(p.Reader()))
}
