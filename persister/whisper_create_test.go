package persister

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	whisper "github.com/go-graphite/go-whisper"
)

func TestStoreHistoricalPointsInNewWhisper(t *testing.T) {
	const now = 1700000000
	const retention = "1s:2h"
	nowAt := func() time.Time { return time.Unix(now, 0) }
	for _, tc := range []struct {
		name       string
		metric     string
		compressed bool
	}{
		{name: "classic", metric: "test.metric"},
		{name: "compressed", metric: "test.metric", compressed: true},
		{name: "compressed-long-name", metric: "test." + strings.Repeat("x", maxFilenameLength-len(".wsp")), compressed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cache := &fakeCache{}
			p := NewWhisper(dir, WhisperSchemas{{
				Name:         "test",
				Pattern:      regexp.MustCompile(".*"),
				RetentionStr: retention,
				Retentions:   whisper.MustParseRetentionDefs(retention),
				Compressed:   &tc.compressed,
			}}, NewWhisperAggregation(), nil, cache.pop, cache.confirm, cache.pop)
			p.SetFLock(true)
			p.whisperNow = nowAt
			path, ok := p.whisperPath(tc.metric)
			if !ok {
				t.Fatal("metric path rejected")
			}
			sidecar := whisper.OutOfOrderSidecarPath(path)
			if tc.compressed {
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(sidecar, []byte("superseded sidecar"), 0600); err != nil {
					t.Fatal(err)
				}
			}

			// Compare the first persister write with the direct Whisper path.
			want := []*whisper.TimeSeriesPoint{{Time: now - 121, Value: 7}, {Time: now - 120, Value: -3}}
			for _, point := range want {
				cache.add(tc.metric, int64(point.Time), point.Value)
			}
			p.store(tc.metric)
			if confirmed := cache.confirmedPoints(); confirmed != len(want) {
				t.Fatalf("confirmed %d points, want %d", confirmed, len(want))
			}
			if _, err := os.Stat(sidecar); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("sidecar after creation: %v", err)
			}

			direct, err := whisper.CreateWithOptions(filepath.Join(dir, "direct.wsp"), whisper.MustParseRetentionDefs(retention), whisper.Average, .5, &whisper.Options{
				Compressed: tc.compressed,
				Now:        nowAt,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer direct.Close()
			if err := direct.UpdateMany(want); err != nil {
				t.Fatal(err)
			}
			expected, err := direct.ArchivePoints(0)
			if err != nil {
				t.Fatal(err)
			}
			if len(expected) != len(want) {
				t.Fatalf("direct Whisper kept %d points, want %d", len(expected), len(want))
			}

			reopened, err := p.openWhisper(path, true)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if reopened.IsCompressed() != tc.compressed {
				t.Fatalf("compressed = %v, want %v", reopened.IsCompressed(), tc.compressed)
			}
			got, err := reopened.ArchivePoints(0)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, expected) {
				t.Fatalf("stored points = %v, direct Whisper = %v", got, expected)
			}
		})
	}
}
