//go:build !linux && !darwin

package prompart

import "time"

// Keep fresh checks on platforms without a suspend-aware proof clock.
func intakeProofClock() time.Duration { return 0 }
