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

func runOnline(host, secret, action string, opt store.OnlineReclaimOptions) error {
	if secret == "" {
		return errors.New("online mode requires -secret-file")
	}
	if action != "start" && action != "resume" && action != "status" && action != "cancel" {
		return errors.New("invalid online action")
	}
	c, err := remote.New(host, secret, opt.Apply || action == "cancel")
	if err != nil {
		return err
	}
	// Initial catalog construction can exceed the ordinary maintenance timeout.
	c.HTTP.Timeout = 30 * time.Minute
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var st store.OnlineReclaimStatus
	request := func(action string) error {
		return c.DoContext(ctx, http.MethodPost, onlineEndpoint, struct {
			Action  string
			Options store.OnlineReclaimOptions
		}{action, opt}, &st)
	}
	if action == "status" {
		err = c.DoContext(ctx, http.MethodGet, onlineEndpoint, nil, &st)
	} else {
		err = request(action)
	}
	if err != nil {
		return err
	}
	for action != "status" && action != "cancel" && st.State != "done" && st.State != "idle" {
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
