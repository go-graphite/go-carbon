package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// syncRateFile is the live --rate control of a sync state directory. `storectl
// rate` writes it; a running sync applies a changed value within
// syncRatePollInterval, and a later --resume without --rate restores it. An
// explicit --rate on resume wins and rewrites the file. This is a manual knob:
// nothing but an operator writes it.
const (
	syncRateFile         = "rate.json"
	syncRatePollInterval = 5 * time.Second
)

type syncRateControl struct {
	Rate int64  `json:"rate"` // bytes per second; 0 unlimited
	Time string `json:"time"`
	By   string `json:"by"` // "storectl rate" or "--rate"
}

func readSyncRateControl(state string) (*syncRateControl, error) {
	data, err := os.ReadFile(filepath.Join(state, syncRateFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var c syncRateControl
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", syncRateFile, err)
	}
	if c.Rate < 0 {
		return nil, fmt.Errorf("%s: negative rate %d", syncRateFile, c.Rate)
	}
	return &c, nil
}

func writeSyncRateControl(state string, rate int64, by string) error {
	data, err := json.Marshal(syncRateControl{Rate: rate, Time: time.Now().UTC().Format(time.RFC3339Nano), By: by})
	if err != nil {
		return err
	}
	return atomicSyncConfigFile(filepath.Join(state, syncRateFile), append(data, '\n'))
}

// setCeiling replaces the operator ceiling; the cache governor keeps applying
// its own lower rate on top. It returns the previous ceiling.
func (r *syncRateLimit) setCeiling(rate int64) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	old := r.bytesPerSecond
	r.bytesPerSecond = rate
	if now := time.Now(); r.next.After(now.Add(time.Second)) {
		// Do not keep pacing debt accrued at a slower old ceiling.
		r.next = now.Add(time.Second)
	}
	return old
}

// adoptRateControl runs before the resume config is saved, so the effective
// rate is also recorded in config.json.
func (c *syncCommand) adoptRateControl() (*syncRateControl, error) {
	ctl, err := readSyncRateControl(c.sync.state)
	if err != nil || ctl == nil {
		return ctl, err
	}
	if c.explicit["rate"] {
		if ctl.Rate != c.rate {
			event("sync_rate_changed", map[string]any{"from": ctl.Rate, "to": c.rate, "by": "--rate", "reason": "explicit --rate on resume replaces the live rate control"})
			return ctl, writeSyncRateControl(c.sync.state, c.rate, "--rate")
		}
		return ctl, nil
	}
	if ctl.Rate != c.rate {
		event("sync_rate_changed", map[string]any{"from": c.rate, "to": ctl.Rate, "by": ctl.By, "set_at": ctl.Time, "reason": "restored from " + syncRateFile})
	}
	c.rate = ctl.Rate
	if c.config.Flags != nil {
		c.config.Flags["rate"] = strconv.FormatInt(ctl.Rate, 10)
	}
	return ctl, nil
}

// watchRateControl applies a changed rate file to the running sync.
func watchRateControl(ctx context.Context, state string, limiter *syncRateLimit, interval time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	last, _ := readSyncRateControl(state)
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			ctl, err := readSyncRateControl(state)
			if err != nil {
				event("sync_rate_control_invalid", map[string]any{"level": "warn", "error": err.Error(), "kept": true})
				continue
			}
			if ctl == nil || last != nil && *ctl == *last {
				continue
			}
			last = ctl
			old := limiter.setCeiling(ctl.Rate)
			event("sync_rate_changed", map[string]any{"from": old, "to": ctl.Rate, "by": ctl.By, "set_at": ctl.Time, "reason": "live " + syncRateFile})
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// SyncRateMain implements `storectl rate --state DIR BYTES_PER_SECOND`.
func SyncRateMain(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("storectl rate", flag.ContinueOnError)
	state := flags.String("state", "", "sync state directory (the --resume directory)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *state == "" {
		return errors.New("usage: storectl rate --state DIR [BYTES_PER_SECOND]; 0 is unlimited")
	}
	if _, err := os.Stat(filepath.Join(*state, "config.json")); err != nil {
		return fmt.Errorf("--state is not a sync state directory: %w", err)
	}
	if flags.NArg() == 0 {
		ctl, err := readSyncRateControl(*state)
		if err != nil {
			return err
		}
		if ctl == nil {
			_, err = fmt.Fprintln(out, "no live rate set; the saved --rate applies")
			return err
		}
		_, err = fmt.Fprintf(out, "rate %d bytes/s (set %s by %s)\n", ctl.Rate, ctl.Time, ctl.By)
		return err
	}
	if flags.NArg() != 1 {
		return errors.New("usage: storectl rate --state DIR [BYTES_PER_SECOND]")
	}
	rate, err := strconv.ParseInt(flags.Arg(0), 10, 64)
	if err != nil || rate < 0 {
		return fmt.Errorf("rate must be a non-negative integer of bytes per second, got %q", flags.Arg(0))
	}
	if err := writeSyncRateControl(*state, rate, "storectl rate"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "rate %d bytes/s written; a running sync applies it within %s (event sync_rate_changed), later resumes keep it\n", rate, syncRatePollInterval)
	return err
}
