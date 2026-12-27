package replay

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func buildLargeReplayExactFixture(n int) ([]*models.TestCase, []*models.Mock) {
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const numTests = 40
	cases := make([]*models.TestCase, numTests)
	for i := 0; i < numTests; i++ {
		start := base.Add(time.Duration(i*10+2) * time.Second)
		cases[i] = &models.TestCase{
			Name: fmt.Sprintf("test-%02d", i+1),
			Kind: models.HTTP,
			HTTPReq: models.HTTPReq{
				Timestamp: start,
			},
			HTTPResp: models.HTTPResp{
				Timestamp: start.Add(4 * time.Second),
			},
		}
	}
	stored := make([]*models.Mock, n)
	for i := 0; i < n; i++ {
		gap := i % (numTests + 1)
		var at time.Time
		if gap == 0 {
			at = base.Add(time.Duration(i%1000) * time.Microsecond)
		} else {
			at = cases[gap-1].HTTPResp.Timestamp.Add(time.Second + time.Duration(i%1000)*time.Microsecond)
		}
		stored[i] = &models.Mock{
			Name: fmt.Sprintf("mock-%06d", i),
			Kind: models.PostgresV3,
			Spec: models.MockSpec{
				ReqTimestampMock: at,
				ResTimestampMock: at.Add(time.Millisecond),
			},
		}
	}
	return cases, stored
}

func TestExactPlanAndWindowOwnership_PresizedExactCapacities(t *testing.T) {
	r := &Replayer{logger: zap.NewNop()}
	cases, stored := buildLargeReplayExactFixture(30000)

	mappings, worker, _ := r.windowOwnershipOf("set-30k", cases, "presize-test", nil, stored)
	if len(worker) != 30000 {
		t.Fatalf("len(worker) = %d, want 30000", len(worker))
	}
	if cap(worker) != len(worker) {
		t.Fatalf("cap(worker) = %d != len(worker) = %d: DeriveWindowMappingsWith grew slice", cap(worker), len(worker))
	}

	p := newExactPlanWithExcluded(mappings, worker, nil, stored)
	if len(p.worker) != 30000 {
		t.Fatalf("len(p.worker) = %d, want 30000", len(p.worker))
	}
	if cap(p.worker) != len(p.worker) {
		t.Fatalf("cap(p.worker) = %d != len(p.worker) = %d: p.worker grew via doubling instead of pre-sizing", cap(p.worker), len(p.worker))
	}
	if len(p.workerSet) != 30000 {
		t.Fatalf("len(p.workerSet) = %d, want 30000", len(p.workerSet))
	}
	if p.pool != nil {
		t.Fatalf("p.pool = %v, want nil when every stored mock is in worker scope", p.pool)
	}

	// Verify pool-only set preserves nil worker/workerSet and pre-sizes pool.
	pPool := newExactPlanWithExcluded(nil, nil, nil, stored)
	if pPool.worker != nil || pPool.workerSet != nil {
		t.Fatalf("expected nil worker/workerSet on pool-only set, got len=%d/%d", len(pPool.worker), len(pPool.workerSet))
	}
	if len(pPool.pool) != 30000 || cap(pPool.pool) != 30000 {
		t.Fatalf("pool len/cap = %d/%d, want 30000/30000", len(pPool.pool), cap(pPool.pool))
	}

	// Verify skipped worker entries (all excluded/non-data-plane) still leave worker nil.
	excluded := make(map[string]bool, 3)
	smallStored := []*models.Mock{{Name: "a"}, {Name: "b"}}
	excluded["a"] = true
	excluded["b"] = true
	pSkipped := newExactPlanWithExcluded(nil, []models.MockEntry{{Name: "a"}, {Name: "b"}}, excluded, smallStored)
	if pSkipped.worker != nil || pSkipped.workerSet != nil {
		t.Fatalf("expected nil worker/workerSet when all worker entries excluded, got %+v / %+v", pSkipped.worker, pSkipped.workerSet)
	}
	if !reflect.DeepEqual(pSkipped.pool, []string{"a", "b"}) {
		t.Fatalf("pool = %v, want [a b]", pSkipped.pool)
	}
}

func TestNewExactPlanConsumingWorker_ReusesBackingArrayAndClearsTail(t *testing.T) {
	stored := []*models.Mock{
		{Name: "w-1", Kind: models.PostgresV3},
		{Name: "owned-1", Kind: models.PostgresV3},
		{Name: "w-2", Kind: models.PostgresV3},
		{Name: "excl-1", Kind: models.PostgresV3},
		{Name: "w-3", Kind: models.PostgresV3},
	}
	mappings := map[string][]models.MockEntry{
		"test-1": {{Name: "owned-1"}},
	}
	excluded := map[string]bool{"excl-1": true}
	src := []models.MockEntry{
		{Name: "w-1", Place: "test-1"},
		{Name: "owned-1", Place: "test-1"},
		{Name: "w-2", Place: "test-1"},
		{Name: "excl-1", Place: "test-1"},
		{Name: "w-3", Place: "test-1"},
	}
	srcCopy := append([]models.MockEntry(nil), src...)
	wantPlan := newExactPlanWithExcluded(mappings, srcCopy, excluded, stored)

	origFirstAddr := &src[0]
	gotPlan := newExactPlanConsumingWorker(mappings, src, excluded, stored)

	if !reflect.DeepEqual(gotPlan.worker, wantPlan.worker) {
		t.Fatalf("worker = %+v, want %+v", gotPlan.worker, wantPlan.worker)
	}
	if !reflect.DeepEqual(gotPlan.workerSet, wantPlan.workerSet) {
		t.Fatalf("workerSet = %+v, want %+v", gotPlan.workerSet, wantPlan.workerSet)
	}
	if !reflect.DeepEqual(gotPlan.pool, wantPlan.pool) {
		t.Fatalf("pool = %+v, want %+v", gotPlan.pool, wantPlan.pool)
	}
	if len(gotPlan.worker) != 3 || &gotPlan.worker[0] != origFirstAddr {
		t.Fatalf("expected p.worker to reuse src backing array in place (orig=%p got=%p)", origFirstAddr, &gotPlan.worker[0])
	}
	if cap(gotPlan.worker) != len(gotPlan.worker) {
		t.Fatalf("cap(p.worker) = %d, want %d (clamped to len)", cap(gotPlan.worker), len(gotPlan.worker))
	}
	for i := len(gotPlan.worker); i < len(src); i++ {
		if !reflect.DeepEqual(src[i], models.MockEntry{}) {
			t.Fatalf("tail slot src[%d] = %+v, want zeroed MockEntry", i, src[i])
		}
	}

	// All entries dropped -> nil worker/workerSet and entire backing slice cleared.
	allDrop := []models.MockEntry{{Name: "excl-1", Place: "test-1"}}
	gotEmpty := newExactPlanConsumingWorker(nil, allDrop, excluded, stored)
	if gotEmpty.worker != nil || gotEmpty.workerSet != nil {
		t.Fatalf("expected nil worker/workerSet when all dropped, got %+v / %+v", gotEmpty.worker, gotEmpty.workerSet)
	}
	if !reflect.DeepEqual(allDrop[0], models.MockEntry{}) {
		t.Fatalf("dropped slot allDrop[0] = %+v, want zeroed MockEntry", allDrop[0])
	}
}

func BenchmarkWindowOwnershipAndExactPlan_Worker30k(b *testing.B) {
	r := &Replayer{logger: zap.NewNop()}
	cases, stored := buildLargeReplayExactFixture(30000)

	b.Run("windowOwnershipOf", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, worker, _ := r.windowOwnershipOf("set-30k", cases, "bench", nil, stored)
			if len(worker) != 30000 {
				b.Fatalf("len(worker) = %d", len(worker))
			}
		}
	})

	mappings, worker, _ := r.windowOwnershipOf("set-30k", cases, "bench", nil, stored)
	b.Run("newExactPlanWithExcluded", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			p := newExactPlanWithExcluded(mappings, worker, nil, stored)
			if len(p.worker) != 30000 {
				b.Fatalf("len(p.worker) = %d", len(p.worker))
			}
		}
	})

	b.Run("newExactPlanConsumingWorker", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			p := newExactPlanConsumingWorker(mappings, worker, nil, stored)
			if len(p.worker) != 30000 {
				b.Fatalf("len(p.worker) = %d", len(p.worker))
			}
		}
	})
}
