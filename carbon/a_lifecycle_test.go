package carbon

import "testing"

// Schedule the longest independent matrices first so their waits overlap the
// shorter application tests. Their cases have private processes and fixtures.
func TestPendingReadsBeforePersistenceAndInput(t *testing.T) {
	t.Parallel() // Children own isolated processes in the bounded storage pool.
	testPendingReadFormats(t)
}

func TestStoreInputFallbackKeepsEveryPoint(t *testing.T) {
	parallelTestMatrix(t)
	testStoreInputFallbackKeepsEveryPoint(t)
}

func TestSharedStoreRestartHandsInputOver(t *testing.T) {
	parallelTestMatrix(t)
	testSharedStoreRestartHandsInputOver(t)
}

func TestRestartHandsInputOver(t *testing.T) {
	parallelTestMatrix(t)
	testRestartHandsInputOver(t)
}

func TestShutdownWaitsForActiveRead(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	testShutdownWaitsForActiveRead(t)
}

func TestDumpStopStopsPersisterAlongsideWarmup(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	testDumpStopStopsPersisterAlongsideWarmup(t)
}

func TestIncrementalBuckydPreservesOwnershipAndMixedIndex(t *testing.T) {
	parallelTestMatrix(t)
	testIncrementalBuckydPreservesOwnershipAndMixedIndex(t)
}
