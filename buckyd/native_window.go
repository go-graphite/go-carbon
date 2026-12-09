package buckyd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

const (
	windowOff    = "off"
	windowShadow = "shadow"
	windowDirect = "direct"
)

type nativeWindowCanary struct {
	mu       sync.Mutex
	deadline time.Time
	admitted int
	active   bool
	paused   bool
	cache    func() (occupancy float64, available bool)
}

type NativeWindowCanaryStatus struct {
	Mode             string
	RemainingRanges  int
	RemainingSeconds float64
	Active, Paused   bool
}

func configureNativeWindow(c *Config) error {
	if mode, ok := os.LookupEnv("GO_CARBON_NATIVE_WINDOW_COMMIT"); ok {
		c.NativeWindowCommit = mode
	}
	switch c.NativeWindowCommit {
	case "", windowOff:
		c.NativeWindowCommit = windowOff
		return nil
	case windowShadow, windowDirect:
	default:
		return fmt.Errorf("invalid native-window-commit %q", c.NativeWindowCommit)
	}
	if source, ok := os.LookupEnv("GO_CARBON_NATIVE_WINDOW_CANARY_SOURCE"); ok {
		c.NativeWindowSource = source
	}
	var err error
	for _, setting := range []struct {
		env   string
		value *int64
	}{
		{"GO_CARBON_NATIVE_WINDOW_CANARY_FROM", &c.NativeWindowFrom},
		{"GO_CARBON_NATIVE_WINDOW_CANARY_UNTIL", &c.NativeWindowUntil},
	} {
		if v, ok := os.LookupEnv(setting.env); ok {
			*setting.value, err = strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("%s: %w", setting.env, err)
			}
		}
	}
	for _, setting := range []struct {
		env   string
		value *int
	}{
		{"GO_CARBON_NATIVE_WINDOW_CANARY_MAX_RANGES", &c.NativeWindowMaxRanges},
		{"GO_CARBON_NATIVE_WINDOW_CANARY_MAX_SECONDS", &c.NativeWindowMaxSeconds},
	} {
		if v, ok := os.LookupEnv(setting.env); ok {
			*setting.value, err = strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("%s: %w", setting.env, err)
			}
		}
	}
	source, err := url.Parse(c.NativeWindowSource)
	if err != nil || source.Hostname() == "" || source.User != nil ||
		(source.Scheme != "http" && source.Scheme != "https") || source.RawQuery != "" ||
		source.Fragment != "" || (source.Path != "" && source.Path != "/") {
		return errors.New("native-window-source must be one HTTP or HTTPS origin")
	}
	window := chunkstore.NativeWindow{From: c.NativeWindowFrom, Until: c.NativeWindowUntil}
	if err := window.Validate(); err != nil {
		return fmt.Errorf("native window canary bounds: %w", err)
	}
	maxRanges := 4096
	if c.NativeWindowCommit == windowShadow {
		maxRanges = 64
	}
	if c.NativeWindowMaxRanges == 0 {
		c.NativeWindowMaxRanges = maxRanges
	}
	if c.NativeWindowMaxSeconds == 0 {
		c.NativeWindowMaxSeconds = 3600
	}
	if c.NativeWindowMaxRanges < 1 || c.NativeWindowMaxRanges > maxRanges ||
		c.NativeWindowMaxSeconds < 1 || c.NativeWindowMaxSeconds > 3600 {
		return errors.New("native window canary range or duration budget exceeds the mode limit")
	}
	return nil
}

// SetNativeWindowCache installs the local cache health signal before listening.
func (s *Service) SetNativeWindowCache(cache func() (float64, bool)) {
	s.nativeWindow.mu.Lock()
	defer s.nativeWindow.mu.Unlock()
	s.nativeWindow.cache = cache
}

func (s *Service) nativeWindowHealthyLocked() bool {
	c := &s.nativeWindow
	occupancy, available := 0.0, false
	if c.cache != nil {
		occupancy, available = c.cache()
	}
	c.paused = !available || occupancy >= .25 || c.paused && occupancy >= .20 || s.storagePressure(s.store.Stats())
	return !c.paused
}

func (s *Service) nativeWindowHealthy() bool {
	c := &s.nativeWindow
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Before(c.deadline) && s.nativeWindowHealthyLocked()
}

func (s *Service) nativeWindowAdmission(r chunkstore.NativeRange) (string, func()) {
	cfg, c := &s.config, &s.nativeWindow
	if cfg.NativeWindowCommit == windowOff || !r.Combine || r.Window == nil ||
		r.Source != cfg.NativeWindowSource || r.Window.From != cfg.NativeWindowFrom || r.Window.Until != cfg.NativeWindowUntil {
		return windowOff, func() {}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active || c.admitted >= cfg.NativeWindowMaxRanges ||
		!time.Now().Before(c.deadline) || !s.nativeWindowHealthyLocked() {
		return windowOff, func() {}
	}
	c.admitted++
	c.active = true
	return cfg.NativeWindowCommit, func() {
		c.mu.Lock()
		c.active = false
		c.mu.Unlock()
	}
}

func (s *Service) NativeWindowCanaryStatus() NativeWindowCanaryStatus {
	c := &s.nativeWindow
	c.mu.Lock()
	defer c.mu.Unlock()
	status := NativeWindowCanaryStatus{Mode: s.config.NativeWindowCommit, Active: c.active, Paused: c.paused}
	if status.Mode != windowOff {
		status.RemainingSeconds = max(0, time.Until(c.deadline).Seconds())
		status.RemainingRanges = s.config.NativeWindowMaxRanges - c.admitted
	}
	return status
}

func (s *Service) importNativePull(ctx context.Context, request nativePullRequest, names []string) (chunkstore.NativeReceipt, error) {
	r := request.Range
	mode, release := s.nativeWindowAdmission(r)
	defer release()
	read := func(importer func(io.Reader) (chunkstore.NativeReceipt, error)) (chunkstore.NativeReceipt, error) {
		response, err := s.nativeExport(ctx, r.Source, request.Session, names, r.Window, r.MergeSession, r.Combine)
		if err != nil {
			return chunkstore.NativeReceipt{}, err
		}
		defer response.Body.Close()
		return importer(response.Body)
	}
	if mode == windowShadow {
		_, err := read(func(input io.Reader) (chunkstore.NativeReceipt, error) {
			return chunkstore.NativeReceipt{}, s.store.NativeWindowShadow(ctx, r, input)
		})
		if err != nil {
			zapwriter.Logger("buckyd").Warn("native window shadow failed", zap.Error(err))
		}
	}
	if mode == windowDirect {
		direct := func(input io.Reader) (chunkstore.NativeReceipt, error) {
			return s.store.NativeWindowDirectImportChecked(ctx, r, input, s.nativeWindowHealthy)
		}
		receipt, err := read(direct)
		if errors.Is(err, chunkstore.ErrNativeWindowChanged) && s.nativeWindowHealthy() {
			receipt, err = read(direct)
		}
		if !errors.Is(err, chunkstore.ErrNativeWindowPaused) {
			return receipt, err
		}
	}
	return read(func(input io.Reader) (chunkstore.NativeReceipt, error) {
		return s.store.NativeImport(ctx, r, input)
	})
}
