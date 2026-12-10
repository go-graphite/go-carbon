package carbon

import "testing"

// Schedule the longest independent matrices first so their waits overlap the
// shorter application tests. Their cases have private processes and fixtures.
func TestPendingReadsBeforePersistenceAndInput(t *testing.T) {
	runLifecycleMatrix(t, "pending reads across checkpoint formats", testPendingReadFormats)
}

func TestStoreInputFallbackKeepsEveryPoint(t *testing.T) {
	parallelTestMatrix(t)
	testStoreInputFallbackKeepsEveryPoint(t)
}

func TestSharedStoreRestartHandsInputOver(t *testing.T) {
	runLifecycleMatrix(t, "shared-store input handoff", testSharedStoreRestartHandsInputOver)
}

func TestRestartHandsInputOver(t *testing.T) {
	runLifecycleMatrix(t, "restart and input handoff", testRestartHandsInputOver)
}

func TestShutdownWaitsForActiveRead(t *testing.T) {
	requireFullCarbonTest(t)
	t.Parallel()
	testShutdownWaitsForActiveRead(t)
}

func TestDumpStopStopsPersisterAlongsideWarmup(t *testing.T) {
	runLifecycleMatrix(t, "persister stop during checkpoint warmup", testDumpStopStopsPersisterAlongsideWarmup)
}

func TestIncrementalBuckydPreservesOwnershipAndMixedIndex(t *testing.T) {
	parallelTestMatrix(t)
	testIncrementalBuckydPreservesOwnershipAndMixedIndex(t)
}
