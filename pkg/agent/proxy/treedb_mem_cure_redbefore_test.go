package proxy

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeRedBeforeMemMock(name string, ts time.Time, lifetime models.Lifetime, filtered bool, path string) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.REDIS,
		Spec: models.MockSpec{
			Metadata:         map[string]string{"type": "mocks"},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			GenericRequests: []models.Payload{
				{Message: []models.OutputBinary{{Type: "utf-8", Data: "GET " + path}}},
			},
			GenericResponses: []models.Payload{
				{Message: []models.OutputBinary{{Type: "utf-8", Data: "+OK " + name}}},
			},
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:   lifetime,
			IsFiltered: filtered,
		},
	}
}

// TestTreeDbMemCure_NextDay8070NoEagerDupStructures uses only fields already
// present on cab910b471f3 so it runs unmodified as a RED-BEFORE proof on the
// base head (where unfiltered.byName holds 8,000 entries and
// unfilteredByKind[REDIS].rbt duplicates all 8,000 nodes) and GREEN-AFTER on
// the cured head, while logging live HeapAlloc MiB before and after.
func TestTreeDbMemCure_NextDay8070NoEagerDupStructures(t *testing.T) {
	const (
		nFiltered   = 70
		nUnfiltered = 8000
	)
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	winStart := base.Add(time.Hour)
	winEnd := winStart.Add(time.Minute)

	filtered := make([]*models.Mock, nFiltered)
	for i := 0; i < nFiltered; i++ {
		filtered[i] = makeRedBeforeMemMock(fmt.Sprintf("rb-pt-%04d", i), winStart.Add(time.Duration(i)*time.Millisecond), models.LifetimePerTest, true, fmt.Sprintf("/k/%d", i%32))
	}
	unfiltered := make([]*models.Mock, nUnfiltered)
	poolNames := make([]string, nUnfiltered)
	for i := 0; i < nUnfiltered; i++ {
		name := fmt.Sprintf("rb-pool-%05d", i)
		poolNames[i] = name
		unfiltered[i] = makeRedBeforeMemMock(name, base.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession, false, fmt.Sprintf("/p/%d", i%64))
	}

	runtime.GC()
	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	mm := NewMockManager(nil, nil, zap.NewNop())
	defer mm.Close()
	mm.SetMocksWithWindow(filtered, unfiltered, winStart, winEnd)
	mm.ServeExactPoolWithTrailing("pause-0", poolNames, nil, nil)
	mm.ServeExactWorker(poolNames[:16])

	gotUnf, err := mm.GetUnFilteredMocks()
	if err != nil || len(gotUnf) != nUnfiltered {
		t.Fatalf("GetUnFilteredMocks len=%d err=%v, want %d", len(gotUnf), err, nUnfiltered)
	}
	gotKind, err := mm.GetUnFilteredMocksByKind(models.REDIS)
	if err != nil || len(gotKind) != nUnfiltered {
		t.Fatalf("GetUnFilteredMocksByKind len=%d err=%v, want %d", len(gotKind), err, nUnfiltered)
	}
	res, err := mm.findResidentMockByName(models.REDIS, "rb-pool-04321")
	if err != nil || res == nil || res.Name != "rb-pool-04321" {
		t.Fatalf("findResidentMockByName = (%v, %v)", res, err)
	}

	runtime.GC()
	runtime.GC()
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	deltaMiB := float64(int64(msAfter.HeapAlloc)-int64(msBefore.HeapAlloc)) / (1024 * 1024)

	mm.treesMu.RLock()
	unfRoot := mm.unfiltered
	unfKind := mm.unfilteredByKind[models.REDIS]
	mm.treesMu.RUnlock()

	unfRoot.mu.RLock()
	unfByNameLen := len(unfRoot.byName)
	unfRoot.mu.RUnlock()

	dupRbtSize := 0
	if unfKind != nil && unfKind.rbt != nil {
		unfKind.mu.RLock()
		dupRbtSize = unfKind.rbt.Size()
		unfKind.mu.RUnlock()
	}
	t.Logf("MEM_PROOF heap_delta_mib=%.2f unf_byName_len=%d unfKind_dup_rbt_size=%d",
		deltaMiB, unfByNameLen, dupRbtSize)

	if unfByNameLen != 0 {
		t.Fatalf("eager unfiltered.byName holds %d entries (want 0; lazy/fast-path must avoid duplicate 8k name map)", unfByNameLen)
	}
	if dupRbtSize != 0 {
		t.Fatalf("single-kind unfilteredByKind[REDIS] duplicated %d rbt nodes (want 0; must alias root)", dupRbtSize)
	}
}
