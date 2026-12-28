package replay

import (
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

func TestExactPlanLoad30kNoSecondCopyAndStagedZeroCopy(t *testing.T) {
	const N = 30000
	stored := make([]*models.Mock, N)
	worker := make([]models.MockEntry, N)
	for i := 0; i < N; i++ {
		name := fmt.Sprintf("mock-%05d", i)
		stored[i] = &models.Mock{Name: name, Kind: models.Mongo}
		place := ""
		if i > 0 {
			place = "test-1"
		}
		worker[i] = models.MockEntry{
			Name:      name,
			Kind:      string(models.Mongo),
			Timestamp: 1798397040 + int64(i),
			Place:     place,
		}
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	p := newExactPlanWithExcluded(nil, worker, nil, stored)
	p.order = []string{"test-1", "test-2"}
	gotOrder := p.stagedOrder()
	gotStaged := p.staged()

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	deltaMB := float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / (1 << 20)
	t.Logf("30k exactPlan+stagedOrder+staged heap delta = %.2f MB (before=%.2f MB after=%.2f MB)",
		deltaMB, float64(before.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20))

	if len(p.worker) != N {
		t.Fatalf("len(p.worker) = %d, want %d", len(p.worker), N)
	}
	if len(gotStaged) != N {
		t.Fatalf("len(staged) = %d, want %d", len(gotStaged), N)
	}
	if !reflect.DeepEqual(gotOrder, []string{"test-1", "test-2"}) {
		t.Fatalf("stagedOrder = %v, want [test-1 test-2]", gotOrder)
	}
	if &p.worker[0] != &worker[0] {
		t.Fatalf("p.worker allocated a second copy instead of reusing worker slice")
	}
	if cap(p.worker) != len(p.worker) {
		t.Fatalf("cap(p.worker) = %d, want %d (3-index cap guard)", cap(p.worker), len(p.worker))
	}
	if &gotStaged[0] != &p.worker[0] {
		t.Fatalf("staged() allocated a duplicate slice when unheld is empty")
	}
	if cap(gotStaged) != len(gotStaged) {
		t.Fatalf("cap(staged) = %d, want %d (3-index cap guard)", cap(gotStaged), len(gotStaged))
	}
	if p.workerSet != nil {
		t.Fatalf("p.workerSet eagerly allocated %d entries at load; want lazy nil", len(p.workerSet))
	}
	if deltaMB > 2.0 {
		t.Fatalf("30k exactPlan+staged heap delta = %.2f MB, want <= 2.00 MB", deltaMB)
	}

	// Verify concurrent isWorker builds workerSet lazily without data races.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := id; i < 2000; i += 16 {
				if !p.isWorker(fmt.Sprintf("mock-%05d", i)) {
					t.Errorf("isWorker(mock-%05d) = false, want true", i)
					return
				}
				if p.isWorker("not-a-worker") {
					t.Errorf("isWorker(not-a-worker) = true, want false")
					return
				}
			}
		}(g)
	}
	wg.Wait()

	runtime.KeepAlive(stored)
	runtime.KeepAlive(worker)
	runtime.KeepAlive(gotStaged)
	runtime.KeepAlive(p)
}

func TestExactPlanSlowPathsDoNotMutateCallerAndHandleUnheld(t *testing.T) {
	t.Run("filtered and reusable worker does not mutate caller slice", func(t *testing.T) {
		orig := []models.MockEntry{
			{Name: "w-1", Kind: string(models.Mongo), Place: "test-1"},
			{Name: "w-dup", Kind: string(models.Mongo), Place: "test-1"},
			{Name: "w-dup", Kind: string(models.Mongo), Place: "test-2"},
			{Name: "w-rule", Kind: string(models.Mongo), Place: "test-1", Reason: models.WorkerRuleReason("r1")},
			{Name: "w-unheld", Kind: string(models.Mongo), Place: "test-2"},
		}
		snapshot := append([]models.MockEntry(nil), orig...)
		stored := []*models.Mock{
			{Name: "w-1", Kind: models.Mongo},
			{Name: "w-dup", Kind: models.Mongo},
			{Name: "w-rule", Kind: models.Mongo},
		}
		p := newExactPlanWithExcluded(nil, orig, nil, stored)
		if !reflect.DeepEqual(orig, snapshot) {
			t.Fatalf("caller worker slice mutated:\ngot  %+v\nwant %+v", orig, snapshot)
		}
		if len(p.worker) != 4 {
			t.Fatalf("len(p.worker) = %d, want 4: %+v", len(p.worker), p.worker)
		}
		if p.worker[2].Place != "" || !p.worker[2].Optional {
			t.Fatalf("reusable worker entry not normalized: %+v", p.worker[2])
		}
		staged := p.staged()
		if len(staged) != 3 {
			t.Fatalf("len(staged) = %d, want 3 (excluding unheld): %+v", len(staged), staged)
		}
		p.order = []string{"test-1", "test-2"}
		if got := p.stagedOrder(); !reflect.DeepEqual(got, []string{"test-1", "test-2"}) {
			t.Fatalf("stagedOrder = %v, want [test-1 test-2]", got)
		}
	})

	t.Run("all unheld returns nil staged and nil stagedOrder", func(t *testing.T) {
		worker := []models.MockEntry{
			{Name: "u-1", Kind: string(models.Mongo), Place: "test-1"},
		}
		p := newExactPlanWithExcluded(nil, worker, nil, nil)
		p.order = []string{"test-1"}
		if got := p.staged(); got != nil {
			t.Fatalf("staged() = %+v, want nil", got)
		}
		if got := p.stagedOrder(); got != nil {
			t.Fatalf("stagedOrder() = %v, want nil", got)
		}
	})
}

type lazyWorkerConcInstr struct {
	Instrumentation
}

func (lazyWorkerConcInstr) ServesConcurrent() bool { return true }

func TestOverlapCandidatesExcludesWorkerWhenWorkerSetLazyNil(t *testing.T) {
	base := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	cases := []*models.TestCase{
		{
			Name:     "test-1",
			Kind:     models.HTTP,
			HTTPReq:  models.HTTPReq{Timestamp: base},
			HTTPResp: models.HTTPResp{Timestamp: base.Add(4 * time.Second)},
		},
		{
			Name:     "test-2",
			Kind:     models.HTTP,
			HTTPReq:  models.HTTPReq{Timestamp: base.Add(2 * time.Second)},
			HTTPResp: models.HTTPResp{Timestamp: base.Add(6 * time.Second)},
		},
	}
	mkOwn := &models.Mock{
		Name: "m-own",
		Kind: models.Mongo,
		Spec: models.MockSpec{
			ReqTimestampMock: base.Add(3 * time.Second),
			ResTimestampMock: base.Add(3*time.Second + 10*time.Millisecond),
		},
	}
	mkWorker := &models.Mock{
		Name: "m-worker",
		Kind: models.Mongo,
		Spec: models.MockSpec{
			ReqTimestampMock: base.Add(3*time.Second + 20*time.Millisecond),
			ResTimestampMock: base.Add(3*time.Second + 30*time.Millisecond),
		},
	}
	stored := []*models.Mock{mkOwn, mkWorker}
	mappings := map[string][]models.MockEntry{
		"test-1": {{Name: "m-own", Kind: string(models.Mongo)}},
		"test-2": {},
	}
	worker := []models.MockEntry{
		{Name: "m-worker", Kind: string(models.Mongo), Place: "test-1"},
	}

	for _, fromWindows := range []bool{false, true} {
		t.Run(fmt.Sprintf("fromWindows=%v", fromWindows), func(t *testing.T) {
			p := newExactPlanWithExcluded(mappings, worker, nil, stored)
			if p.workerSet != nil {
				t.Fatalf("expected lazy nil workerSet after newExactPlanWithExcluded, got len=%d", len(p.workerSet))
			}
			r := &Replayer{
				exact:           p,
				instrumentation: lazyWorkerConcInstr{},
			}
			r.planOverlapCandidatesWithCounts("test-set-0", cases, nil, fromWindows, nil, stored)

			if p.overlap == nil {
				t.Fatalf("fromWindows=%v: expected non-nil overlap plan for overlapping tests", fromWindows)
			}
			for _, tm := range p.overlap.mocks {
				if tm.name == "m-worker" {
					t.Fatalf("fromWindows=%v: worker mock m-worker leaked into overlap.mocks=%+v", fromWindows, p.overlap.mocks)
				}
			}
			if len(p.overlap.mocks) != 1 || p.overlap.mocks[0].name != "m-own" {
				t.Fatalf("fromWindows=%v: overlap.mocks=%+v, want only m-own", fromWindows, p.overlap.mocks)
			}
			if !p.isWorker("m-worker") {
				t.Fatalf("fromWindows=%v: expected isWorker(m-worker)=true", fromWindows)
			}
		})
	}
}
