package replay

import (
	"fmt"
	"testing"

	"go.keploy.io/server/v3/pkg/models"
)

func TestExactPlanCompactNoEagerOwnedSetAndZeroAllocStaged(t *testing.T) {
	const (
		numTests     = 20
		mocksPerTest = 50
		workerCount  = 1500
		sharedName   = "shared-multi-owner-mock"
	)
	mappings := make(map[string][]models.MockEntry, numTests)
	stored := make([]*models.Mock, 0, numTests*mocksPerTest+workerCount+1)
	stored = append(stored, &models.Mock{Name: sharedName, Kind: models.HTTP})
	for ti := 0; ti < numTests; ti++ {
		testID := fmt.Sprintf("test-%d", ti)
		entries := make([]models.MockEntry, 0, mocksPerTest+1)
		for mi := 0; mi < mocksPerTest; mi++ {
			name := fmt.Sprintf("t%d-m%d", ti, mi)
			entries = append(entries, models.MockEntry{Name: name, Kind: string(models.HTTP)})
			stored = append(stored, &models.Mock{Name: name, Kind: models.HTTP})
		}
		if ti == 0 || ti == 1 {
			// Guard #3: a mock can appear in >1 test's owned list.
			entries = append(entries, models.MockEntry{Name: sharedName, Kind: string(models.HTTP)})
		}
		mappings[testID] = entries
	}
	worker := make([]models.MockEntry, 0, workerCount)
	for wi := 0; wi < workerCount; wi++ {
		name := fmt.Sprintf("worker-%d", wi)
		worker = append(worker, models.MockEntry{Name: name, Kind: string(models.HTTP)})
		stored = append(stored, &models.Mock{Name: name, Kind: models.HTTP})
	}

	plan := newExactPlanWithExcluded(mappings, worker, nil, stored)

	if plan.ownedSet != nil {
		t.Fatalf("newExactPlanWithExcluded eagerly allocated ownedSet (%d tests); want nil until lazily needed", len(plan.ownedSet))
	}

	// Verify exact ownership + multi-owner parity (Guard #3).
	if !plan.isOwnedByTest("test-0", sharedName) || !plan.isOwnedByTest("test-1", sharedName) {
		t.Fatalf("multi-owner mock %q must be owned by both test-0 and test-1", sharedName)
	}
	if plan.isOwnedByTest("test-2", sharedName) {
		t.Fatalf("multi-owner mock %q must not be owned by test-2", sharedName)
	}
	if plan.isOwnedExclusivelyByOtherTest("test-0", sharedName) {
		t.Fatalf("multi-owner mock %q must NOT be exclusively owned by another test relative to test-0", sharedName)
	}
	if !plan.isOwnedExclusivelyByOtherTest("test-2", sharedName) {
		t.Fatalf("multi-owner mock %q MUST be owned by another test relative to test-2", sharedName)
	}
	if !plan.isOwnedExclusivelyByOtherTest("test-0", "t1-m0") {
		t.Fatalf("t1-m0 MUST be exclusively owned by another test relative to test-0")
	}

	// Verify staged() returns all 1500 worker mocks with zero allocations when unheld is empty.
	if got := len(plan.staged()); got != workerCount {
		t.Fatalf("len(plan.staged()) = %d, want %d", got, workerCount)
	}
	allocs := testing.AllocsPerRun(20, func() {
		s := plan.staged()
		if len(s) != workerCount {
			t.Fatalf("unexpected staged len %d", len(s))
		}
	})
	if allocs > 0 {
		t.Fatalf("plan.staged() allocated %.1f allocs/call with 0 unheld mocks; want 0", allocs)
	}
}
