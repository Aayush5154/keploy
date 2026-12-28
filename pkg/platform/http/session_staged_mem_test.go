package http

import (
	"fmt"
	"reflect"
	"runtime"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
)

func TestCopyMockParamsCompactWorker30k(t *testing.T) {
	const N = 30000
	runtime.GC()
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	var firstCopy, lastCopy models.MockEntry
	recorded, rebuild := func() (models.MockFilterParams, func(models.MockFilterParams) models.MockFilterParams) {
		worker := make([]models.MockEntry, N)
		for i := 0; i < N; i++ {
			worker[i] = models.MockEntry{
				Name:      fmt.Sprintf("mock-%05d", i),
				Kind:      string(models.Mongo),
				Timestamp: 1798397040 + int64(i),
				Place:     "test-1",
			}
		}
		worker[0].Sources = []models.DeclaredSource{
			{
				Rule:  "clock-1",
				Kind:  "clock",
				Field: "body.ts",
				Clock: &models.ClockOffset{
					Min:    -time.Second,
					Max:    time.Second,
					Res:    time.Millisecond,
					Zone:   "UTC",
					Layout: time.RFC3339,
				},
			},
			{
				Rule:  "minted-1",
				Kind:  "minted",
				Field: "body.id",
				Minted: &models.MintedForm{
					Prefix: "ord-",
					MinLen: 8,
					MaxLen: 36,
				},
			},
		}
		firstCopy = worker[0]
		lastCopy = worker[N-1]

		params := models.MockFilterParams{
			Exact: &models.ExactServing{
				Stage:  true,
				Pool:   []string{"pool-0"},
				Worker: worker,
				Order:  []string{"test-1", "test-2"},
			},
		}
		rec, reb := copyMockParams(params)
		// Mutate caller's slice before returning to verify isolation.
		worker[0].Name = "mutated-by-caller"
		return rec, reb
	}()

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	retainedMB := float64(int64(after.HeapAlloc)-int64(base.HeapAlloc)) / (1 << 20)
	t.Logf("copyMockParams 30k worker retained = %.2f MB (recorded.Exact.Worker len=%d)",
		retainedMB, len(recorded.Exact.Worker))

	if recorded.Exact.Worker != nil {
		t.Fatalf("recorded.Exact.Worker pins %d entries; want nil (compacted until rebuild)", len(recorded.Exact.Worker))
	}
	if retainedMB > 2.0 {
		t.Fatalf("copyMockParams 30k retained heap = %.2f MB, want <= 2.00 MB", retainedMB)
	}

	// Rebuild twice (simulating two agent restarts) and verify fidelity + immutability.
	for round := 1; round <= 2; round++ {
		rebuilt := rebuild(recorded)
		if rebuilt.Exact == nil || len(rebuilt.Exact.Worker) != N {
			t.Fatalf("round %d: rebuilt worker len = %d, want %d", round, len(rebuilt.Exact.Worker), N)
		}
		if !reflect.DeepEqual(rebuilt.Exact.Worker[0], firstCopy) {
			t.Fatalf("round %d: worker[0] = %+v, want %+v", round, rebuilt.Exact.Worker[0], firstCopy)
		}
		if !reflect.DeepEqual(rebuilt.Exact.Worker[N-1], lastCopy) {
			t.Fatalf("round %d: worker[%d] = %+v, want %+v", round, N-1, rebuilt.Exact.Worker[N-1], lastCopy)
		}
		if recorded.Exact.Worker != nil {
			t.Fatalf("round %d: rebuild mutated recorded.Exact.Worker", round)
		}
	}
}
