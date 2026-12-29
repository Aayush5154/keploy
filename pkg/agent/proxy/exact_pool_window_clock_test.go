package proxy

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

// TestExactPoolWindow_ByteCapDefersGiantCohortInsteadOfBulkAdmitting proves
// that a single cohort with poolCount <= giantCohortThreshold (4,096) whose
// estimated decoded footprint exceeds maxCohortAdmitBytes (32 MiB) is deferred
// as a giant cohort instead of bulk-admitting hundreds of MiB into w.resident,
// and streams cleanly on demand via StreamWindowOffHeapCohort.
func TestExactPoolWindow_ByteCapDefersGiantCohortInsteadOfBulkAdmitting(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-0", "GET", "/boot", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	// 50 mocks (<< 4,096 count threshold) with 200 KiB request bodies each:
	// ~10 MiB stored -> ~45 MiB estimated decoded (> 32 MiB cohort byte cap).
	const cohortN = 50
	bigBody := strings.Repeat("x", 200<<10)
	poolNames := make([]string, 0, cohortN)
	for i := 0; i < cohortN; i++ {
		nm := fmt.Sprintf("big-pool-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/big-cohort", bigBody, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	pw, err := NewExactPoolWindow(disk, 128<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/big-cohort", "", t0))
	require.NotEmpty(t, ks)
	key := ks[0]

	endCall := mm.BeginWindowCall()
	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	endCall()

	require.True(t, integrations.HasDeferredGiantCohort(mm, models.HTTP, key),
		"cohort >32 MiB estimated decoded bytes (even with count <= 4096) must defer as giant instead of bulk-admitting")
	require.Equal(t, int64(0), pw.residentBytesAtom.Load(),
		"byte-capped giant cohort must not bulk-admit into w.resident")

	// Streaming on demand must still visit all 50 recordings cleanly.
	streamed := 0
	err = pw.StreamOffHeapCohort(mm, models.HTTP, []string{key}, 10, func(chunk []*models.Mock) bool {
		streamed += len(chunk)
		return true
	})
	require.NoError(t, err)
	require.Equal(t, cohortN, streamed, "byte-capped giant cohort must still stream all recordings on demand")
}

// TestExactPoolWindow_PendingEvictDrainsWhenInFlightHitsZero proves that when
// EvictOverBudget runs while a matcher call holds BeginWindowCall (inFlight>0),
// eviction is deferred (not dropped on the floor) and drains immediately once
// the last in-flight call finishes.
func TestExactPoolWindow_PendingEvictDrainsWhenInFlightHitsZero(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-0", "GET", "/boot", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	const poolN = 25
	pad := strings.Repeat("p", 4096)
	poolNames := make([]string, 0, poolN)
	for i := 0; i < poolN; i++ {
		nm := fmt.Sprintf("evict-pool-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "GET", fmt.Sprintf("/evict/%d", i), pad, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	const budget int64 = 128 << 10
	pw, err := NewExactPoolWindow(disk, budget, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	keyFor := func(path string) string {
		ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "GET", path, "", t0))
		require.NotEmpty(t, ks)
		return ks[0]
	}

	// Admit over the 128 KiB budget while holding BeginWindowCall.
	hold := mm.BeginWindowCall()
	for i := 0; i < poolN; i++ {
		require.NoError(t, mm.EnsureWindowCohort(models.HTTP, keyFor(fmt.Sprintf("/evict/%d", i))))
	}
	require.Greater(t, pw.residentBytesAtom.Load(), budget)

	// EvictOverBudget while inFlight==1 must defer without dropping resident mocks yet.
	pw.EvictOverBudget(mm)
	require.Greater(t, pw.residentBytesAtom.Load(), budget,
		"in-flight call must keep resident mocks until BeginWindowCall ends")

	// Releasing the last in-flight call must immediately drain the deferred eviction
	// without waiting for another view boundary.
	hold()
	require.Equal(t, int64(0), pw.InFlight())
	require.LessOrEqual(t, pw.residentBytesAtom.Load(), budget,
		"deferred EvictOverBudget must drain immediately when inFlight drops to 0")
	require.Greater(t, pw.evictCount.Load(), int64(0))
}

// TestExactPoolWindow_StreamOffHeapChunkByteBound proves B9 cure (a):
// streaming a deferred giant cohort with chunkSize=256 MUST flush chunks at
// maxStreamChunkBytes (4 MiB estimated decoded bytes) in both phase 1
// (streamOffHeapCohortPrimaryIn) and phase 2 (streamOffHeapCohortIdxs),
// preserving exact order and completeness while preventing 256-mock multi-MB
// simultaneous decode spikes.
func TestExactPoolWindow_StreamOffHeapChunkByteBound(t *testing.T) {
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	boot := makeTestPoolHTTPMock("boot-stream-0", "GET", "/boot-stream", "", t0.Add(-time.Second))
	require.NoError(t, disk.Add(boot))

	// 50 mocks with 200 KiB bodies each (~900 KiB est decoded each -> ~45 MiB total > 32 MiB).
	const cohortN = 50
	bigBody := strings.Repeat("x", 200<<10)
	poolNames := make([]string, 0, cohortN)
	for i := 0; i < cohortN; i++ {
		nm := fmt.Sprintf("stream-big-%03d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/stream-chunk-bound", bigBody, t0.Add(time.Duration(i+2)*time.Second))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	pw, err := NewExactPoolWindow(disk, 128<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow([]*models.Mock{boot}, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	ks, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/stream-chunk-bound", "", t0))
	require.NotEmpty(t, ks)
	key := ks[0]

	endCall := mm.BeginWindowCall()
	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	endCall()
	require.True(t, integrations.HasDeferredGiantCohort(mm, models.HTTP, key))

	// Phase 1: StreamOffHeapCohort(chunkSize=256) must yield <= 6 mocks/chunk (4 MiB est cap).
	var p1Names []string
	maxP1Chunk := 0
	err = pw.StreamOffHeapCohort(mm, models.HTTP, []string{key}, 256, func(chunk []*models.Mock) bool {
		if len(chunk) > maxP1Chunk {
			maxP1Chunk = len(chunk)
		}
		for _, m := range chunk {
			p1Names = append(p1Names, m.Name)
		}
		return true
	})
	require.NoError(t, err)
	require.Equal(t, poolNames, p1Names, "phase 1 stream must yield every mock in exact order")
	require.LessOrEqual(t, maxP1Chunk, 6, "phase 1 chunk length must be byte-bounded (<= 4 MiB est), got %d", maxP1Chunk)

	// Phase 2: defer all entries in phase 1, then stream via streamOffHeapCohortIdxs(chunkSize=256).
	v := mm.activeReadView()
	deferred, setGen, pubGen, stopped, err := pw.streamOffHeapCohortPrimaryIn(
		mm, v, models.HTTP, []string{key}, 256,
		func(string) bool { return true },
		func([]*models.Mock) bool { return true },
	)
	require.NoError(t, err)
	require.False(t, stopped)
	require.Len(t, deferred, cohortN)

	var p2Names []string
	maxP2Chunk := 0
	stopped2, err := pw.streamOffHeapCohortIdxs(mm, v, setGen, pubGen, models.HTTP, deferred, 256, func(chunk []*models.Mock) bool {
		if len(chunk) > maxP2Chunk {
			maxP2Chunk = len(chunk)
		}
		for _, m := range chunk {
			p2Names = append(p2Names, m.Name)
		}
		return true
	})
	require.NoError(t, err)
	require.False(t, stopped2)
	require.Equal(t, poolNames, p2Names, "phase 2 stream must yield every deferred mock in exact order")
	require.LessOrEqual(t, maxP2Chunk, 6, "phase 2 chunk length must be byte-bounded (<= 4 MiB est), got %d", maxP2Chunk)
}
