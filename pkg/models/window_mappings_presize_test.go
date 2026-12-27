package models

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func buildLargeWindowedFixture(n int, workerRatio int) ([]TestWindow, []WindowedMock) {
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	const numTests = 40
	windows := make([]TestWindow, numTests)
	for i := 0; i < numTests; i++ {
		start := base.Add(time.Duration(i*10+2) * time.Second)
		windows[i] = TestWindow{
			TestCase: fmt.Sprintf("test-%02d", i+1),
			Start:    start,
			End:      start.Add(4 * time.Second),
		}
	}
	mocks := make([]WindowedMock, n)
	for i := 0; i < n; i++ {
		var at time.Time
		if workerRatio == 100 || (workerRatio > 0 && i%100 < workerRatio) {
			gap := i % (numTests + 1)
			if gap == 0 {
				at = base.Add(time.Duration(i%1000) * time.Microsecond)
			} else {
				at = windows[gap-1].End.Add(time.Second + time.Duration(i%1000)*time.Microsecond)
			}
		} else {
			tw := windows[i%numTests]
			at = tw.Start.Add(time.Millisecond + time.Duration(i%1000)*time.Microsecond)
		}
		mocks[i] = WindowedMock{
			Name:     fmt.Sprintf("mock-%06d", i),
			Kind:     PostgresV3,
			At:       at,
			Res:      at.Add(time.Millisecond),
			Place:    at,
			TestMock: true,
		}
	}
	return windows, mocks
}

func TestDeriveWindowMappingsWith_PresizedExactCapacitiesAndNilParity(t *testing.T) {
	t.Run("empty_preserves_nil_worker_and_routed", func(t *testing.T) {
		base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
		ws := []TestWindow{{TestCase: "test-1", Start: base, End: base.Add(time.Second)}}
		got := DeriveWindowMappingsWith(ws, nil, DeriveOptions{})
		if got.Worker != nil {
			t.Fatalf("Worker = %#v, want nil when empty", got.Worker)
		}
		if got.Routed != nil {
			t.Fatalf("Routed = %#v, want nil when empty", got.Routed)
		}
		if len(got.Tests) != 1 || got.Tests[0].Mocks == nil || len(got.Tests[0].Mocks) != 0 {
			t.Fatalf("Tests = %#v, want 1 test with non-nil empty Mocks slice", got.Tests)
		}
	})

	t.Run("worker_heavy_30k_exact_capacity_no_growth_waste", func(t *testing.T) {
		ws, ms := buildLargeWindowedFixture(30000, 100)
		got := DeriveWindowMappingsWith(ws, ms, DeriveOptions{})
		if len(got.Worker) != 30000 {
			t.Fatalf("len(Worker) = %d, want 30000", len(got.Worker))
		}
		if cap(got.Worker) != len(got.Worker) {
			t.Fatalf("cap(Worker) = %d != len(Worker) = %d: slice grew via doubling instead of pre-sizing", cap(got.Worker), len(got.Worker))
		}
		if got.Routed != nil {
			t.Fatalf("Routed = %#v, want nil", got.Routed)
		}
		for i, tc := range got.Tests {
			if len(tc.Mocks) != 0 {
				t.Fatalf("Tests[%d].Mocks len = %d, want 0", i, len(tc.Mocks))
			}
		}
	})

	t.Run("in_test_heavy_30k_exact_capacity_and_nil_worker", func(t *testing.T) {
		ws, ms := buildLargeWindowedFixture(30000, 0)
		got := DeriveWindowMappingsWith(ws, ms, DeriveOptions{})
		if got.Worker != nil {
			t.Fatalf("Worker = %#v, want nil on in-test-only set", got.Worker)
		}
		totalOwned := 0
		for i, tc := range got.Tests {
			totalOwned += len(tc.Mocks)
			if cap(tc.Mocks) != len(tc.Mocks) {
				t.Fatalf("Tests[%d] cap(Mocks) = %d != len(Mocks) = %d: slice grew instead of pre-sizing", i, cap(tc.Mocks), len(tc.Mocks))
			}
		}
		if totalOwned != 30000 {
			t.Fatalf("totalOwned = %d, want 30000", totalOwned)
		}
	})

	t.Run("mixed_overlap_inflight_routed_idle_and_bookkeeping_parity", func(t *testing.T) {
		base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
		ws := []TestWindow{
			{TestCase: "t1", Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second), Clock: "clk"},
			{TestCase: "t2", Start: base.Add(15 * time.Second), End: base.Add(25 * time.Second), Clock: "clk"},
			{TestCase: "t3", Start: base.Add(30 * time.Second), End: base.Add(35 * time.Second), Clock: "clk"},
		}
		ms := []WindowedMock{
			// Start-up worker mock
			{Name: "boot-1", Kind: HTTP, At: base.Add(1 * time.Second), Res: base.Add(2 * time.Second), Place: base.Add(1 * time.Second), TestMock: true},
			// Overlapping t1 & t2 -> owned by t1 with group g1
			{Name: "overlap-1", Kind: HTTP, At: base.Add(17 * time.Second), Res: base.Add(18 * time.Second), Place: base.Add(17 * time.Second), TestMock: true},
			// Idle inside t1 -> worker
			{Name: "idle-1", Kind: HTTP, At: base.Add(12 * time.Second), Res: base.Add(13 * time.Second), Place: base.Add(12 * time.Second), TestMock: true, Idle: true},
			// In-flight in the gap between t2 and t3, routed to worker
			{Name: "routed-1", Kind: HTTP, At: base.Add(26 * time.Second), Res: base.Add(31 * time.Second), Place: base.Add(26 * time.Second), TestMock: true, InFlight: true, Clock: "clk", WriteKind: "POST"},
			// In-flight in the gap between t2 and t3, owned by t3
			{Name: "inflight-t3", Kind: HTTP, At: base.Add(28 * time.Second), Res: base.Add(31 * time.Second), Place: base.Add(28 * time.Second), TestMock: true, InFlight: true},
			// Proven background consumer poll outside windows + bookkeeping inside t3
			{Name: "poll-out", Kind: KAFKA, At: base.Add(27 * time.Second), Res: base.Add(27*time.Second + time.Millisecond), Place: base.Add(27 * time.Second), TestMock: true, ConsumerLoop: ConsumerLoopPoll, ConsumerClient: "c1"},
			{Name: "commit-in", Kind: KAFKA, At: base.Add(32 * time.Second), Res: base.Add(32*time.Second + time.Millisecond), Place: base.Add(32 * time.Second), TestMock: true, ConsumerLoop: ConsumerLoopBookkeeping, ConsumerClient: "c1"},
		}
		got := DeriveWindowMappingsWith(ws, ms, DeriveOptions{RouteInFlightWrites: true})
		wantWorkerNames := []string{"boot-1", "idle-1", "routed-1", "poll-out", "commit-in"}
		gotWorkerNames := make([]string, len(got.Worker))
		for i, e := range got.Worker {
			gotWorkerNames[i] = e.Name
		}
		if !reflect.DeepEqual(gotWorkerNames, wantWorkerNames) {
			t.Fatalf("Worker names = %v, want %v", gotWorkerNames, wantWorkerNames)
		}
		if cap(got.Worker) != len(got.Worker) {
			t.Fatalf("cap(Worker) = %d != len(Worker) = %d", cap(got.Worker), len(got.Worker))
		}
		if len(got.Routed) != 1 || got.Routed[0].Mock.Name != "routed-1" || cap(got.Routed) != 1 {
			t.Fatalf("Routed = %+v (cap=%d), want 1 entry cap 1", got.Routed, cap(got.Routed))
		}
		if len(got.Tests[0].Mocks) != 1 || got.Tests[0].Mocks[0].Name != "overlap-1" || got.Tests[0].Mocks[0].Group != "g1" {
			t.Fatalf("t1 mocks = %+v, want [overlap-1 g1]", got.Tests[0].Mocks)
		}
		if len(got.Tests[2].Mocks) != 1 || got.Tests[2].Mocks[0].Name != "inflight-t3" {
			t.Fatalf("t3 mocks = %+v, want [inflight-t3]", got.Tests[2].Mocks)
		}
		if !reflect.DeepEqual(got.Concurrent, []string{"t1", "t2"}) {
			t.Fatalf("Concurrent = %v, want [t1 t2]", got.Concurrent)
		}
	})
}

func BenchmarkDeriveWindowMappingsWith_Worker30k(b *testing.B) {
	ws, ms := buildLargeWindowedFixture(30000, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := DeriveWindowMappingsWith(ws, ms, DeriveOptions{})
		if len(out.Worker) != 30000 {
			b.Fatalf("len(Worker) = %d", len(out.Worker))
		}
	}
}
