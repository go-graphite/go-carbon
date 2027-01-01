package downsize

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Serve the real digest and native copy endpoints. Use the same metadata and
// Whisper-interval point readers as render, without a separate serving index.
type windowStartBackend struct {
	*syncLiveBackend
	stores map[string]*store.Store
}

func (b windowStartBackend) Info(ctx context.Context, host string, names []string) (map[string][]syncArchive, error) {
	out := make(map[string][]syncArchive, len(names))
	for _, name := range names {
		m, err := b.stores[host].Metadata(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, r := range m.Retentions {
			out[name] = append(out[name], syncArchive{Step: int64(r.Step), Points: int64(r.Count)})
		}
	}
	return out, nil
}

func (b windowStartBackend) Fetch(ctx context.Context, host string, names []string, from, until int64) (map[string]syncSeries, error) {
	out := make(map[string]syncSeries, len(names))
	for _, name := range names {
		series, err := b.stores[host].Fetch(ctx, name, int(from), int(until))
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if series != nil {
			out[name] = syncSeries{Start: int64(series.FromTime), Step: int64(series.Step), Values: series.Values}
		}
	}
	return out, nil
}

func TestSyncWindowFillsPointAtStart(t *testing.T) {
	t.Parallel()
	base := testMetricNow/3600*3600 - 3*86400
	for _, tc := range []struct {
		name         string
		windows      syncRanges
		retention    store.Retention
		count, clean int
		value        float64
	}{
		{"minute-zero", syncRanges{{"minute", base, base + 660}}, store.Retention{Step: 60, Count: 10080}, 5, 3, 0},
		{"hourly-short-windows", syncRanges{{"eight-minutes", base, base + 480}, {"thirteen-minutes", base + 86400, base + 86400 + 780}}, store.Retention{Step: 3600, Count: 17520}, 45, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			source, target := nativeControllerStore(t), nativeControllerStore(t)
			donor := httptest.NewServer(nativeControllerService(t, source))
			defer donor.Close()
			survivor := httptest.NewServer(nativeControllerService(t, target))
			defer survivor.Close()
			b := windowStartBackend{newSyncLiveBackend(syncLiveOptions{}), map[string]*store.Store{donor.URL: source, survivor.URL: target}}
			starts := make([]store.Point, 0, len(tc.windows))
			for _, w := range tc.windows {
				starts = append(starts, store.Point{Timestamp: w.From, Value: tc.value})
			}
			// An indexed target can have history outside the windows. Leave a
			// donor point at or beyond Until to catch a widened transfer.
			older := []store.Point{{Timestamp: base - 86400, Value: 7}}
			last := tc.windows[len(tc.windows)-1]
			step := int64(tc.retention.Step)
			donorPoints := append(slices.Clone(starts), store.Point{Timestamp: (last.Until + step - 1) / step * step, Value: 99})
			names := make([]string, tc.count)
			for i := range names {
				name := fmt.Sprintf("window.start.%02d", i)
				names[i] = name
				cfg := store.MetricConfig{Name: name, Retentions: []store.Retention{tc.retention}, AggregationMethod: store.Sum}
				if tc.retention.Step == 3600 && i%2 == 1 {
					cfg.AggregationMethod = store.Max
				}
				seed := func(db *store.Store, points []store.Point) {
					_, err := db.CreateFromSnapshot(ctx, store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg}, Archives: []store.Archive{{Retention: tc.retention, Points: points}}})
					if err != nil {
						t.Fatal(err)
					}
				}
				seed(source, donorPoints)
				targetPoints := older
				if i < tc.clean {
					targetPoints = append(slices.Clone(older), starts...)
				}
				seed(target, targetPoints)
			}
			state := t.TempDir()
			namesFile := filepath.Join(state, "names")
			if err := os.WriteFile(namesFile, []byte(strings.Join(names, "\n")+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			o := syncOptions{to: survivor.URL, from: []string{donor.URL}, state: state, namesFile: namesFile, batch: 50, streams: 4, maxRounds: 2, windows: tc.windows, includeShort: true, now: func() time.Time { return time.Unix(testMetricNow, 0) }}
			if err := runSync(ctx, o, b); err != nil {
				t.Fatal(err)
			}
			want := append(slices.Clone(older), starts...)
			for _, n := range names {
				snap, err := target.Snapshot(ctx, n)
				if err != nil {
					t.Fatal(err)
				}
				if got := snap.Archives[0].Points; !slices.Equal(got, want) {
					t.Fatalf("%s target points = %v, want %v", n, got, want)
				}
			}
		})
	}
}
