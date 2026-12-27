package models

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

func TestDeriveWindowMappings_OmitTimestampsParityAndHeap(t *testing.T) {
	base := time.Date(2026, 12, 27, 7, 0, 0, 0, time.UTC)
	windows := []TestWindow{
		{TestCase: "test-1", Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{TestCase: "test-2", Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	const nWorker = 30000
	mocks := make([]WindowedMock, 0, nWorker+10)
	for i := 0; i < nWorker; i++ {
		at := base.Add(time.Duration(i) * time.Microsecond)
		mocks = append(mocks, WindowedMock{
			Name:     fmt.Sprintf("mock-w-%05d", i),
			Kind:     PostgresV3,
			At:       at,
			Res:      at.Add(500 * time.Microsecond),
			Place:    at,
			TestMock: true,
		})
	}
	// Normal in-window mock.
	mocks = append(mocks, WindowedMock{
		Name:     "mock-in-t1",
		Kind:     PostgresV3,
		At:       base.Add(12 * time.Second),
		Res:      base.Add(12*time.Second + time.Millisecond),
		Place:    base.Add(12 * time.Second),
		TestMock: true,
	})
	// In-flight mock sent before test-2 and answered inside test-2 (must retain
	// formatted timestamps even when OmitTimestamps is true for noteAhead).
	mocks = append(mocks, WindowedMock{
		Name:     "mock-inflight-t2",
		Kind:     HTTP,
		At:       base.Add(29 * time.Second),
		Res:      base.Add(31 * time.Second),
		Place:    base.Add(29 * time.Second),
		TestMock: true,
		InFlight: true,
	})

	withTS := DeriveWindowMappings(windows, mocks)
	noTS := DeriveWindowMappingsWith(windows, mocks, DeriveOptions{OmitTimestamps: true})

	if len(withTS.Worker) != len(noTS.Worker) || len(noTS.Worker) != nWorker {
		t.Fatalf("worker len mismatch: withTS=%d noTS=%d want=%d", len(withTS.Worker), len(noTS.Worker), nWorker)
	}
	for i := range noTS.Worker {
		a, b := withTS.Worker[i], noTS.Worker[i]
		if a.Name != b.Name || a.Kind != b.Kind || a.Place != b.Place || a.Timestamp != b.Timestamp || a.Optional != b.Optional {
			t.Fatalf("worker[%d] mismatch: withTS=%+v noTS=%+v", i, a, b)
		}
		if a.ReqTimestampMock == "" || a.ResTimestampMock == "" {
			t.Fatalf("default DeriveWindowMappings must keep RFC3339 timestamps for mappings.yaml: %+v", a)
		}
		if b.ReqTimestampMock != "" || b.ResTimestampMock != "" {
			t.Fatalf("OmitTimestamps worker[%d] unexpectedly formatted timestamps: %+v", i, b)
		}
	}
	if len(noTS.Tests) != 2 || len(noTS.Tests[0].Mocks) != 1 || len(noTS.Tests[1].Mocks) != 1 {
		t.Fatalf("unexpected test ownership: %+v", noTS.Tests)
	}
	if e := noTS.Tests[0].Mocks[0]; e.Name != "mock-in-t1" || e.ReqTimestampMock != "" || e.ResTimestampMock != "" {
		t.Fatalf("normal in-window entry under OmitTimestamps should omit timestamp strings, got %+v", e)
	}
	if e := noTS.Tests[1].Mocks[0]; e.Name != "mock-inflight-t2" || e.ReqTimestampMock == "" || e.ResTimestampMock == "" {
		t.Fatalf("in-flight test entry must retain formatted timestamps for noteAhead, got %+v", e)
	}

	// Drop parity results before measuring independent live-heap deltas so GC
	// reclamation of earlier slices does not skew either measurement.
	withTS = WindowMappings{}
	noTS = WindowMappings{}

	runtime.GC()
	runtime.GC()
	var m0, m1, m2, m3 runtime.MemStats
	runtime.ReadMemStats(&m0)
	keepNoTS := DeriveWindowMappingsWith(windows, mocks, DeriveOptions{OmitTimestamps: true})
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&m1)
	runtime.KeepAlive(keepNoTS)
	keepNoTS = WindowMappings{}

	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&m2)
	keepWithTS := DeriveWindowMappings(windows, mocks)
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&m3)
	runtime.KeepAlive(keepWithTS)
	runtime.KeepAlive(mocks)

	noTSDelta := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	withTSDelta := int64(m3.HeapAlloc) - int64(m2.HeapAlloc)
	savedBytes := withTSDelta - noTSDelta
	t.Logf("30k DeriveWindowMappings live heap: omitTS=%.2f MiB, withTS=%.2f MiB, saved=%.2f MiB",
		float64(noTSDelta)/(1<<20), float64(withTSDelta)/(1<<20), float64(savedBytes)/(1<<20))
	if savedBytes < 1<<20 {
		t.Fatalf("expected OmitTimestamps to save >= 1 MiB on 30k mocks, saved %.2f MiB", float64(savedBytes)/(1<<20))
	}
}
