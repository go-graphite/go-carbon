package v2daemon

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	// These fixtures send only a few KiB per producer. Keep the full producer
	// and owner geometry without allocating production-sized dispatch rings.
	// Set this before tests start so parallel tests never mutate the environment.
	if os.Getenv("CORE_STREAM_BYTES") == "" {
		if err := os.Setenv("CORE_STREAM_BYTES", "65536"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// Drain submits packets asynchronously. Wait for the owners to take the
// entire wave before asking one producer to seal every owner's head.
func sealDrainedProducers(s *Store) error {
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for s.Core.Observe().DispatchBytes != 0 {
		select {
		case <-poll.C:
		case <-timeout.C:
			return errors.New("core dispatch did not drain")
		}
	}
	for _, p := range s.Producers {
		if p.cursor != 0 {
			if err := p.Flush(); err != nil {
				return err
			}
			break
		}
	}
	for i, p := range s.Producers {
		if got := s.Core.DurableFrontier(i); got != p.cursor {
			return fmt.Errorf("producer %d sealed cursor %d, want %d", i, got, p.cursor)
		}
	}
	return nil
}
