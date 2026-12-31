//go:build !race

package carbon

// raceEnabled reports a -race build, whose instrumentation and sync.Pool
// dropping change allocation counts.
const raceEnabled = false
