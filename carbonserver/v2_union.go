package carbonserver

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-whisper"
	"go.uber.org/zap"
)

// SetNativeGraphiteReader enables native HTTP reads before the listener starts.
// The caller owns the reader. A classic copy is used for names absent from the
// native dictionary.
func (listener *CarbonserverListener) SetNativeGraphiteReader(reader *v2read.Reader) {
	listener.nativeArchive = &nativeArchiveReader{reader: reader, now: func() time.Time { return whisper.Now() }, unionClassic: true}
	// A render cache key cannot distinguish requests across L0 commits.
	listener.SetQueryCacheEnabled(false)
}

// A glob expansion failure uses the classic Render error body and status.
type nativeRenderGlobError struct{ error }

func (listener *CarbonserverListener) renderNativeUnion(ctx context.Context, logger *zap.Logger, targets map[timeRange][]target, emit func(response)) error {
	var patterns []string
	literalFastPath := len(listener.globQueryRateLimiters) == 0
	for _, name := range getUniqueMetricNames(targets) {
		if !literalFastPath || !literalRenderTargets([]string{name}) {
			patterns = append(patterns, name)
		}
	}
	var expanded map[string]globs
	if len(patterns) != 0 {
		matches, err := listener.getNativeFindGlobs(ctx, logger, patterns)
		if err != nil {
			if errors.Is(err, os.ErrClosed) {
				return err
			}
			return nativeRenderGlobError{err}
		}
		expanded = getMetricGlobMapFromExpandedGlobs(matches)
	}
	native := listener.nativeArchive
	now := native.now().Unix()
	return native.reader.WithFetch(ctx, func(fetch v2read.FetchFunc) error {
		total := 0
		fetchName := func(name, expression string, tr timeRange, literal bool) error {
			series, err := fetch(name, int64(tr.from), int64(tr.until), now)
			var out response
			switch {
			case errors.Is(err, v2read.ErrNotFound):
				// The native dictionary owns overlapping names, even outside
				// retention or if a requested slot has no data.
				out, err = listener.fetchSingleMetric(ctx, name, expression, tr.from, tr.until)
				if err != nil {
					return ctx.Err() // Classic Render skips failed series.
				}
			case errors.Is(err, v2read.ErrRange):
				return nil
			case err != nil:
				return err
			case series == nil:
				return nil
			default:
				out = nativeRenderSeries(name, expression, tr, series)
			}
			total += len(out.Values)
			if total > v2read.MaxRenderPoints {
				return v2read.ErrTooLarge
			}
			listener.accountNativeRender(name, len(out.Values), literal)
			emit(out)
			return nil
		}
		for tr, names := range targets {
			for _, t := range names {
				if literalFastPath && literalRenderTargets([]string{t.Name}) {
					if err := fetchName(t.Name, t.PathExpression, tr, true); err != nil {
						return err
					}
					continue
				}
				matches := expanded[strings.ReplaceAll(t.Name, "/", ".")]
				for i, name := range matches.Files[:min(len(matches.Files), listener.maxMetricsRendered)] {
					if matches.Leafs[i] {
						if err := fetchName(name, t.PathExpression, tr, false); err != nil {
							return err
						}
					}
				}
			}
		}
		return nil
	})
}

func (listener *CarbonserverListener) nativeMetricInfo(ctx context.Context, name string) (metricInfo, error, bool) {
	info, err := listener.nativeArchive.info(ctx, name)
	if listener.nativeArchive.unionClassic && errors.Is(err, os.ErrNotExist) {
		info, err = listener.getMetricInfo(name)
		return info, err, false
	}
	return info, err, true
}

func missingMetricInfo(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, store.ErrNotFound)
}
