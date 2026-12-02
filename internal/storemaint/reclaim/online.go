package reclaim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/storemaint/remote"
)

const onlineEndpoint = "/v1/maintenance/reclaim-orphans"

func runOnline(host, secret, action string, opt store.OnlineReclaimOptions, rate store.OnlineReclaimRateOptions) error {
	if secret == "" {
		return errors.New("online mode requires -secret-file")
	}
	if action != "start" && action != "resume" && action != "set-rate" && action != "status" && action != "cancel" {
		return errors.New("invalid online action")
	}
	c, err := remote.New(host, secret, opt.Apply || action == "cancel" || action == "resume" || action == "set-rate")
	if err != nil {
		return err
	}
	// Initial catalog construction can exceed the ordinary maintenance timeout.
	c.HTTP.Timeout = 30 * time.Minute
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var st store.OnlineReclaimStatus
	request := func(action string) error {
		var options *store.OnlineReclaimOptions
		var patch *store.OnlineReclaimRateOptions
		if action == "start" {
			options = &opt
		} else if action == "set-rate" || (action == "resume" && rate != (store.OnlineReclaimRateOptions{})) {
			patch = &rate
		}
		return c.DoContext(ctx, http.MethodPost, onlineEndpoint, struct {
			Action  string
			Options *store.OnlineReclaimOptions     `json:",omitempty"`
			Rate    *store.OnlineReclaimRateOptions `json:",omitempty"`
		}{action, options, patch}, &st)
	}
	if action == "status" {
		err = c.DoContext(ctx, http.MethodGet, onlineEndpoint, nil, &st)
	} else {
		err = request(action)
	}
	if err != nil {
		return err
	}
	// Start retains the API's historical zero-as-default behavior. An explicit
	// CLI zero is checkpointed as unpaced before the first destructive step.
	if action == "start" && opt.BytesPerSecond == 0 {
		rate.BytesPerSecond = &opt.BytesPerSecond
		if err = request("set-rate"); err != nil {
			return err
		}
	}
	for action != "status" && action != "cancel" && action != "set-rate" && st.State != "done" && st.State != "idle" {
		if st.State == "paused" {
			timer := time.NewTimer(time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err = request("step"); err != nil {
			return err
		}
	}
	b, err := json.Marshal(st)
	if err == nil {
		fmt.Println(string(b))
	}
	return err
}
