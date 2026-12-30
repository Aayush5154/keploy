package proxy

import (
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// TestSeedStartupOwnedNames_ImmediateBoundaryAndClear verifies that off-heap
// startup names seeded via SeedStartupOwnedNames preserve exactView.startupOwned
// and OwnsStartup across both immediate and boundary-pending stagings, and
// clear cleanly when a subsequent set seeds nil.
func TestSeedStartupOwnedNames_ImmediateBoundaryAndClear(t *testing.T) {
	mm := NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)

	base := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)

	// Immediate install (outside boundaryPending).
	mm.SeedBackgroundRecordings(nil)
	mm.SeedStartupOwnedNames([]string{"boot-offheap-1", "boot-offheap-2"})
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactBackground(models.RecordedWithS12Routing, []string{"boot-offheap-1", "boot-offheap-2"}, nil)
	mm.ServeExactTest("t1", nil)
	v1 := mm.exactView()
	call1 := integrations.NewCallRound(mm.StagingEpoch(), nil).InView(true, true)
	if !v1.startupOwned("boot-offheap-1") || !v1.startupOwned("boot-offheap-2") {
		t.Fatalf("expected immediate SeedStartupOwnedNames to mark boot-offheap-{1,2} startupOwned")
	}
	if !mm.OwnsStartup(call1, "boot-offheap-1") || !mm.OwnsStartup(call1, "boot-offheap-2") {
		t.Fatalf("expected immediate SeedStartupOwnedNames to mark boot-offheap-{1,2} OwnsStartup")
	}
	if v1.startupOwned("other-mock") || mm.OwnsStartup(call1, "other-mock") {
		t.Fatalf("unexpected startupOwned=true for unseeded mock")
	}

	// Boundary-pending parking: names seeded during a set boundary take effect
	// atomically on SetMocksWithWindow and clear on the next set's nil seed.
	mm.ResetForReplaySession()
	mm.SeedBackgroundRecordings(nil)
	mm.SeedStartupOwnedNames([]string{"boot-set2-1"})
	// Prior view still sees set 1 until SetMocksWithWindow commits.
	if !v1.startupOwned("boot-offheap-1") || !mm.OwnsStartup(call1, "boot-offheap-1") {
		t.Fatalf("boundary-pending seed mutated prior set's background install prematurely")
	}
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactBackground(models.RecordedWithS12Routing, []string{"boot-set2-1"}, nil)
	mm.ServeExactTest("t2", nil)
	v2 := mm.exactView()
	call2 := integrations.NewCallRound(mm.StagingEpoch(), nil).InView(true, true)
	if !v2.startupOwned("boot-set2-1") || !mm.OwnsStartup(call2, "boot-set2-1") {
		t.Fatalf("expected boundary-parked SeedStartupOwnedNames to mark boot-set2-1 startupOwned")
	}
	if v2.startupOwned("boot-offheap-1") || mm.OwnsStartup(call2, "boot-offheap-1") {
		t.Fatalf("prior set's startupOwned name leaked across set boundary")
	}
	// Earlier set's call and view still preserve set 1's startup ownership.
	if !v1.startupOwned("boot-offheap-1") || !mm.OwnsStartup(call1, "boot-offheap-1") {
		t.Fatalf("earlier set lost its startupOwned marks after next set installed")
	}

	// Clearing via nil removes all startupOwned names on the next staging.
	mm.ResetForReplaySession()
	mm.SeedBackgroundRecordings(nil)
	mm.SeedStartupOwnedNames(nil)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactBackground(models.RecordedWithS12Routing, []string{"boot-set2-1"}, nil)
	mm.ServeExactTest("t3", nil)
	call3 := integrations.NewCallRound(mm.StagingEpoch(), nil).InView(true, true)
	if mm.exactView().startupOwned("boot-set2-1") || mm.OwnsStartup(call3, "boot-set2-1") {
		t.Fatalf("nil SeedStartupOwnedNames did not clear prior startupOwned names")
	}
}
