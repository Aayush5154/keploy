package proxy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func buildGiantExactPoolWindowFixture(t *testing.T, count int) (*MockManager, *ExactPoolWindow, *DiskMocks, string) {
	t.Helper()
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	poolNames := make([]string, 0, count)
	for i := 0; i < count; i++ {
		nm := fmt.Sprintf("same6k-%05d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/same6000", `{"id":1500001}`, t0.Add(time.Duration(i+1)*time.Millisecond))
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	pw, err := NewExactPoolWindow(disk, 32<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	probeKeys, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/same6000", `{"id":1500001}`, t0))
	require.NotEmpty(t, probeKeys)
	key := probeKeys[0]

	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	require.True(t, mm.HasDeferredGiantCohort(models.HTTP, key))
	return mm, pw, disk, key
}

func buildGiantUnfilteredWindowFixture(t *testing.T, count int) (*MockManager, *UnfilteredWindow, *DiskMocks, string) {
	t.Helper()
	registerTestHTTPExtractor(t)

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	t0 := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)
	for i := 0; i < count; i++ {
		nm := fmt.Sprintf("uf6k-%05d", i)
		mk := makeTestPoolHTTPMock(nm, "POST", "/same6000-uf", `{"id":1500001}`, t0.Add(time.Duration(i+1)*time.Millisecond))
		require.NoError(t, disk.Add(mk))
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
	uw, err := NewUnfilteredWindow(disk, 128<<10, nil, zap.NewNop())
	require.NoError(t, err)
	mm.SetUnfilteredWindow(uw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))

	probeKeys, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", "/same6000-uf", `{"id":1500001}`, t0))
	require.NotEmpty(t, probeKeys)
	key := probeKeys[0]

	require.NoError(t, mm.EnsureWindowCohort(models.HTTP, key))
	require.True(t, mm.HasDeferredGiantCohort(models.HTTP, key))
	return mm, uw, disk, key
}

// TestSharedOffHeapStream_ProgressiveChunksFirst64 proves that giant-cohort
// streaming starts with a 64-recording chunk and grows progressively
// (64 -> 128 -> 256 -> 512 -> 1024 -> 2048) capped at chunkSize, so callers
// that stop on the first match never decode 2,048 recordings upfront.
func TestSharedOffHeapStream_ProgressiveChunksFirst64(t *testing.T) {
	const total = 6000
	mm, _, disk, key := buildGiantExactPoolWindowFixture(t, total)

	loadsBefore := disk.DiskLoads()
	var sizes []int
	var seen int
	require.NoError(t, mm.StreamWindowOffHeapCohort(models.HTTP, []string{key}, 2048, func(chunk []*models.Mock) bool {
		sizes = append(sizes, len(chunk))
		seen += len(chunk)
		return true
	}))
	require.Equal(t, total, seen)
	require.Equal(t, []int{64, 128, 256, 512, 1024, 2048, 1968}, sizes,
		"expected progressive chunk sizes 64->128->256->512->1024->2048->tail")
	require.Equal(t, int64(total), disk.DiskLoads()-loadsBefore)

	// Early stop on chunk 0 must decode ONLY 64 recordings (allow at most one
	// in-flight lookahead chunk if producer raced ahead before detach).
	loadsBeforeStop := disk.DiskLoads()
	var firstLen int
	require.NoError(t, mm.StreamWindowOffHeapCohort(models.HTTP, []string{key}, 2048, func(chunk []*models.Mock) bool {
		firstLen = len(chunk)
		return false
	}))
	require.Equal(t, 64, firstLen)
	require.LessOrEqual(t, disk.DiskLoads()-loadsBeforeStop, int64(64+128+256),
		"early stop on chunk 0 must not decode full cohort (got %d loads)", disk.DiskLoads()-loadsBeforeStop)
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond, "budget must drain to 0 after stream stops")
}

// TestSharedOffHeapStream_200CallersSame6000WalkOnceExactPool proves that 200
// concurrent callers asking for the same 6,000-copy key share ONE off-heap
// walk rather than 200 independent 6,000-mock decodes, while staying bounded
// in decoded bytes across the entire process.
func TestSharedOffHeapStream_200CallersSame6000WalkOnceExactPool(t *testing.T) {
	const (
		total   = 6000
		callers = 200
	)
	mm, _, disk, key := buildGiantExactPoolWindowFixture(t, total)
	globalOffHeapStreamBudget.resetPeaks()

	loadsBefore := disk.DiskLoads()
	var startGate sync.WaitGroup
	startGate.Add(1)
	var ready atomic.Int32
	var done sync.WaitGroup
	var errs atomic.Int32

	for i := 0; i < callers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Add(1)
			startGate.Wait()
			got := 0
			var firstName, lastName string
			err := mm.StreamWindowOffHeapCohort(models.HTTP, []string{key}, 2048, func(chunk []*models.Mock) bool {
				for _, mk := range chunk {
					if firstName == "" {
						firstName = mk.Name
					}
					lastName = mk.Name
				}
				got += len(chunk)
				return true
			})
			if err != nil || got != total || firstName != "same6k-00000" || lastName != fmt.Sprintf("same6k-%05d", total-1) {
				errs.Add(1)
			}
		}()
	}
	for ready.Load() < callers {
		time.Sleep(time.Millisecond)
	}
	startGate.Done()
	done.Wait()

	require.Zero(t, errs.Load(), "every concurrent caller must see all %d recordings in exact canonical order", total)
	loads := disk.DiskLoads() - loadsBefore
	// 200 independent walks would perform 200 * 6,000 = 1,200,000 disk loads.
	require.LessOrEqual(t, loads, int64(total*3),
		"200 concurrent callers on 6,000 copies must share walk (got %d disk loads, single walk=%d)", loads, total)

	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
	_, globalPeak, _ := globalOffHeapStreamBudget.snapshotPeaks()
	require.LessOrEqual(t, globalPeak, defaultGlobalOffHeapStreamBudgetBytes,
		"process-wide decoded stream bytes peak must stay <= budget (got %d)", globalPeak)
}

// TestSharedOffHeapStream_200CallersSame6000WalkOnceUnfiltered proves the same
// shared walk and progressive chunking on UnfilteredWindow (outsideold path).
func TestSharedOffHeapStream_200CallersSame6000WalkOnceUnfiltered(t *testing.T) {
	const (
		total   = 6000
		callers = 200
	)
	mm, uw, disk, key := buildGiantUnfilteredWindowFixture(t, total)
	uw.mu.Lock()
	wantOffHeap := total - len(uw.resident)
	uw.mu.Unlock()
	require.Greater(t, wantOffHeap, 4000, "giant cohort must leave > 4,000 recordings off-heap")
	globalOffHeapStreamBudget.resetPeaks()

	loadsBefore := disk.DiskLoads()
	var startGate sync.WaitGroup
	startGate.Add(1)
	var ready atomic.Int32
	var done sync.WaitGroup
	var errs atomic.Int32
	var firstChunkMax atomic.Int32

	for i := 0; i < callers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Add(1)
			startGate.Wait()
			got := 0
			first := true
			err := mm.StreamWindowOffHeapCohort(models.HTTP, []string{key}, 2048, func(chunk []*models.Mock) bool {
				if first {
					first = false
					for {
						cur := firstChunkMax.Load()
						if int32(len(chunk)) <= cur || firstChunkMax.CompareAndSwap(cur, int32(len(chunk))) {
							break
						}
					}
				}
				got += len(chunk)
				return true
			})
			if err != nil || got != wantOffHeap {
				errs.Add(1)
			}
		}()
	}
	for ready.Load() < callers {
		time.Sleep(time.Millisecond)
	}
	startGate.Done()
	done.Wait()

	require.Zero(t, errs.Load(), "every concurrent caller must see all %d off-heap recordings without error", wantOffHeap)
	require.Equal(t, int32(64), firstChunkMax.Load(), "first chunk on UnfilteredWindow must be 64")
	loads := disk.DiskLoads() - loadsBefore
	require.LessOrEqual(t, loads, int64(total*3),
		"200 concurrent callers on UnfilteredWindow 6,000 copies must share walk (got %d disk loads, single walk=%d)", loads, total)
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
}

// TestSharedOffHeapStream_CallerCancelStopsWalkImmediately proves that when a
// caller's context is cancelled, it detaches immediately and stops the shared
// producer walk instead of decoding the remaining thousands of recordings.
func TestSharedOffHeapStream_CallerCancelStopsWalkImmediately(t *testing.T) {
	const total = 6000
	mm, _, disk, key := buildGiantExactPoolWindowFixture(t, total)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	loadsBefore := disk.DiskLoads()
	chunksSeen := 0
	err := integrations.StreamWindowOffHeapCohortCtx(ctx, mm, models.HTTP, []string{key}, 2048, func(chunk []*models.Mock) bool {
		chunksSeen++
		cancel()
		return true
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, chunksSeen)
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
	loads := disk.DiskLoads() - loadsBefore
	require.Less(t, loads, int64(total/4), "cancelled caller must stop producer early (got %d/%d loads)", loads, total)
}

// TestSharedOffHeapStream_BoundedWaitNeverHangs proves that when the global
// decoded-bytes budget is exhausted by another stream, waiters never hang
// forever and return ErrOffHeapStreamWaitTimeout once maxWait elapses.
func TestSharedOffHeapStream_BoundedWaitNeverHangs(t *testing.T) {
	restore := setOffHeapStreamBudgetForTest(64<<10, 64<<10, 80*time.Millisecond)
	defer restore()

	stopCh := make(chan struct{})
	held, err := globalOffHeapStreamBudget.acquire(context.Background(), "other-key", 64<<10, stopCh, 80*time.Millisecond)
	require.NoError(t, err)
	defer globalOffHeapStreamBudget.release("other-key", held)

	start := time.Now()
	_, waitErr := globalOffHeapStreamBudget.acquire(context.Background(), "blocked-key", 32<<10, stopCh, 80*time.Millisecond)
	elapsed := time.Since(start)
	require.ErrorIs(t, waitErr, ErrOffHeapStreamWaitTimeout)
	require.Less(t, elapsed, time.Second, "bounded wait must return promptly after maxWait")
}

// TestSharedOffHeapStream_TightByteBudget200CallersMultiKey proves process-wide
// byte-budget enforcement and zero-skip Q17 parity under a tight cap with 4
// concurrent keys x 50 callers each (200 concurrent callers total).
func TestSharedOffHeapStream_TightByteBudget200CallersMultiKey(t *testing.T) {
	registerTestHTTPExtractor(t)
	restore := setOffHeapStreamBudgetForTest(2<<20, 1<<20, 4*time.Second)
	defer restore()

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	const (
		numKeys = 4
		perKey  = 4200 // > giantCohortThreshold (4096)
		callers = 50   // 4 * 50 = 200 concurrent callers
	)
	t0 := time.Date(2026, 12, 27, 2, 0, 0, 0, time.UTC)
	poolNames := make([]string, 0, numKeys*perKey)
	keys := make([]string, numKeys)
	for k := 0; k < numKeys; k++ {
		path := fmt.Sprintf("/multi-%d", k)
		for i := 0; i < perKey; i++ {
			nm := fmt.Sprintf("mk-%d-%05d", k, i)
			mk := makeTestPoolHTTPMock(nm, "POST", path, `{"v":1}`, t0.Add(time.Duration(k*perKey+i+1)*time.Millisecond))
			require.NoError(t, disk.Add(mk))
			poolNames = append(poolNames, nm)
		}
		pk, _, _ := integrations.ExtractWindowKeys(makeTestPoolHTTPMock("probe", "POST", path, `{"v":1}`, t0))
		require.NotEmpty(t, pk)
		keys[k] = pk[0]
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	pw, err := NewExactPoolWindow(disk, 32<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)
	for _, k := range keys {
		require.NoError(t, mm.EnsureWindowCohort(models.HTTP, k))
		require.True(t, mm.HasDeferredGiantCohort(models.HTTP, k))
	}

	var startGate sync.WaitGroup
	startGate.Add(1)
	var done sync.WaitGroup
	var errs atomic.Int32
	for kIdx, k := range keys {
		kIdx, k := kIdx, k
		wantFirst := fmt.Sprintf("mk-%d-00000", kIdx)
		wantLast := fmt.Sprintf("mk-%d-%05d", kIdx, perKey-1)
		for c := 0; c < callers; c++ {
			done.Add(1)
			go func() {
				defer done.Done()
				startGate.Wait()
				got := 0
				var first, last string
				sErr := mm.StreamWindowOffHeapCohort(models.HTTP, []string{k}, 512, func(chunk []*models.Mock) bool {
					for _, mk := range chunk {
						if first == "" {
							first = mk.Name
						}
						last = mk.Name
					}
					got += len(chunk)
					return true
				})
				if sErr != nil || got != perKey || first != wantFirst || last != wantLast {
					errs.Add(1)
				}
			}()
		}
	}
	startGate.Done()
	done.Wait()

	require.Zero(t, errs.Load(), "all 200 multi-key callers under tight byte cap must complete with full Q17 parity")
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
}

// TestSharedOffHeapStream_Partitioned200CallersAndAdmitNoRace proves that 200
// concurrent partitioned callers (MySQL path) share one walk and concurrently
// admitting winners via AdmitWindowMock produces zero data races under -race.
func TestSharedOffHeapStream_Partitioned200CallersAndAdmitNoRace(t *testing.T) {
	const (
		total   = 6000
		callers = 200
	)
	mm, _, disk, key := buildGiantExactPoolWindowFixture(t, total)

	loadsBefore := disk.DiskLoads()
	var startGate sync.WaitGroup
	startGate.Add(1)
	var done sync.WaitGroup
	var errs atomic.Int32

	for i := 0; i < callers; i++ {
		i := i
		done.Add(1)
		go func() {
			defer done.Done()
			startGate.Wait()
			var picked *models.Mock
			err := integrations.StreamWindowOffHeapCohortPartitionedCtx(
				context.Background(),
				mm,
				models.HTTP,
				[]string{key},
				2048,
				func(name string) bool { return false },
				func(chunk []*models.Mock) bool {
					if len(chunk) > 0 {
						picked = chunk[i%len(chunk)]
						return false
					}
					return true
				},
				nil,
				nil,
			)
			if err != nil || picked == nil {
				errs.Add(1)
				return
			}
			if aErr := mm.AdmitWindowMock(picked); aErr != nil {
				errs.Add(1)
			}
		}()
	}
	startGate.Done()
	done.Wait()

	require.Zero(t, errs.Load())
	loads := disk.DiskLoads() - loadsBefore
	require.Less(t, loads, int64(total), "200 concurrent early-stop partitioned callers must share chunk 0 (got %d loads)", loads)
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
}

// TestSharedOffHeapStream_AllProductionWrappersQ15 verifies that every
// production MockMemDb wrapper (*MockManager, *heldScope, *roundScope,
// *scopedMockDb) implements WindowOffHeapContextStreamer directly (Q15) and
// honors both streaming and ctx cancellation.
func TestSharedOffHeapStream_AllProductionWrappersQ15(t *testing.T) {
	const total = 4500
	mm, _, _, key := buildGiantExactPoolWindowFixture(t, total)

	held, _ := mm.HoldToRound(mm.MarkCallRound())
	rs := &roundScope{MockManager: mm}
	scoped := &scopedMockDb{MockMemDb: held}

	wrappers := []struct {
		name string
		db   integrations.MockMemDb
	}{
		{"MockManager", mm},
		{"heldScope", held},
		{"roundScope", rs},
		{"scopedMockDb", scoped},
	}

	for _, tc := range wrappers {
		t.Run(tc.name, func(t *testing.T) {
			cs, ok := tc.db.(integrations.WindowOffHeapContextStreamer)
			require.True(t, ok, "%s must implement integrations.WindowOffHeapContextStreamer directly (Q15)", tc.name)

			// 1. Direct interface call sees chunk 0 of size 64.
			firstLen := 0
			require.NoError(t, cs.StreamWindowOffHeapCohortCtx(context.Background(), models.HTTP, []string{key}, 1024, func(chunk []*models.Mock) bool {
				firstLen = len(chunk)
				return false
			}))
			require.Equal(t, 64, firstLen)

			// 2. Cancelled context returns context.Canceled immediately.
			cctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := integrations.StreamWindowOffHeapCohortCtx(cctx, tc.db, models.HTTP, []string{key}, 1024, func(chunk []*models.Mock) bool {
				t.Fatalf("cancelled ctx must not invoke visit on %s", tc.name)
				return true
			})
			require.True(t, errors.Is(err, context.Canceled))

			// 3. Partitioned ctx stream sees chunk 0 of size 64.
			partLen := 0
			require.NoError(t, integrations.StreamWindowOffHeapCohortPartitionedCtx(
				context.Background(), tc.db, models.HTTP, []string{key}, 1024,
				nil,
				func(chunk []*models.Mock) bool {
					partLen = len(chunk)
					return false
				},
				nil, nil,
			))
			require.Equal(t, 64, partLen)
		})
	}
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
}

//  1. 200 concurrent EnsureWindowCohort callers on a fresh 6,000-copy key
//     singleflight into 1 disk key lookup on BOTH ExactPoolWindow (PG request
//     key path) and UnfilteredWindow (outsideold path).
//  2. 200 concurrent PostgreSQL v3 off-heap callers sharing one 6,000-copy
//     request key walk disk once in progressive chunks (64 -> 128 -> ...) and
//     stay strictly within the process-wide decoded-bytes cap.
func TestSharedOffHeapStream_EnsureCohortSingleflightAndPG6000(t *testing.T) {
	const (
		total   = 6000
		callers = 200
		pgHash  = "pg5k_same6000_hash"
		pgKey   = "pgv3:" + pgHash
	)
	models.RegisterRequestKeys(models.PostgresV3, func(m *models.Mock) []string {
		if m != nil && m.Spec.PostgresV3 != nil && m.Spec.PostgresV3.Query != nil && m.Spec.PostgresV3.Query.SQLAstHash != "" {
			return []string{"pgv3:" + m.Spec.PostgresV3.Query.SQLAstHash}
		}
		return nil
	})
	integrations.RegisterExactPoolRequestKeyKind(models.PostgresV3)
	globalOffHeapStreamBudget.resetPeaks()

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	poolNames := make([]string, 0, total)
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("pg-same6k-%05d", i)
		poolNames = append(poolNames, name)
		mk := &models.Mock{
			Version: models.GetVersion(),
			Name:    name,
			Kind:    models.PostgresV3,
			Spec: models.MockSpec{
				ReqTimestampMock: base.Add(time.Duration(i) * time.Millisecond),
				ResTimestampMock: base.Add(time.Duration(i)*time.Millisecond + 100*time.Microsecond),
				PostgresV3: &models.PostgresV3Spec{
					Type: models.PostgresV3TypeQuery,
					Query: &models.PostgresV3QuerySpec{
						SQLAstHash:    pgHash,
						SQLNormalized: "SELECT value FROM own WHERE id = $1",
						InvocationID:  name,
						Lifetime:      "perTest",
					},
				},
			},
		}
		mk.TestModeInfo.SortOrder = int64(i + 1)
		require.NoError(t, disk.Add(mk))
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	pw, err := NewExactPoolWindow(disk, 8<<20, poolNames, false, base, zap.NewNop())
	require.NoError(t, err)
	mm := NewMockManager(nil, nil, zap.NewNop())
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	// 1. 200 concurrent EnsureWindowCohort calls on a fresh 6,000-copy PG key
	// must singleflight to 1 key lookup.
	var ensureGate sync.WaitGroup
	ensureGate.Add(1)
	var ensureReady atomic.Int32
	var ensureDone sync.WaitGroup
	var ensureErrs atomic.Int32
	for i := 0; i < callers; i++ {
		ensureDone.Add(1)
		go func() {
			defer ensureDone.Done()
			ensureReady.Add(1)
			ensureGate.Wait()
			if e := mm.EnsureWindowCohort(models.PostgresV3, pgKey); e != nil {
				ensureErrs.Add(1)
			}
		}()
	}
	for ensureReady.Load() < callers {
		time.Sleep(time.Millisecond)
	}
	ensureGate.Done()
	ensureDone.Wait()
	require.Zero(t, ensureErrs.Load())
	require.True(t, mm.HasDeferredGiantCohort(models.PostgresV3, pgKey))
	require.Equal(t, int64(1), pw.keyLookupCount.Load(), "200 concurrent EnsureWindowCohort calls must singleflight into 1 lookup")

	// 2. 200 concurrent PG off-heap callers share ONE progressive stream.
	loadsBefore := disk.DiskLoads()
	var streamGate sync.WaitGroup
	streamGate.Add(1)
	var streamReady atomic.Int32
	var streamDone sync.WaitGroup
	var streamErrs atomic.Int32
	var firstChunkMax atomic.Int32
	for i := 0; i < callers; i++ {
		streamDone.Add(1)
		go func() {
			defer streamDone.Done()
			streamReady.Add(1)
			streamGate.Wait()
			got := 0
			first := true
			err := mm.StreamWindowOffHeapCohort(models.PostgresV3, []string{pgKey}, 2048, func(chunk []*models.Mock) bool {
				if first {
					first = false
					for {
						cur := firstChunkMax.Load()
						if int32(len(chunk)) <= cur || firstChunkMax.CompareAndSwap(cur, int32(len(chunk))) {
							break
						}
					}
				}
				got += len(chunk)
				return true
			})
			if err != nil || got != total {
				streamErrs.Add(1)
			}
		}()
	}
	for streamReady.Load() < callers {
		time.Sleep(time.Millisecond)
	}
	streamGate.Done()
	streamDone.Wait()
	require.Zero(t, streamErrs.Load())
	require.Equal(t, int32(64), firstChunkMax.Load(), "chunk 0 must be 64 recordings")
	loads := disk.DiskLoads() - loadsBefore
	require.LessOrEqual(t, loads, int64(total*3), "200 concurrent PG callers must share walk (got %d disk loads)", loads)
	require.Eventually(t, func() bool {
		return globalOffHeapStreamBudget.globalInUseBytes() == 0
	}, 2*time.Second, 5*time.Millisecond)
	_, globalPeak, _ := globalOffHeapStreamBudget.snapshotPeaks()
	require.LessOrEqual(t, globalPeak, defaultGlobalOffHeapStreamBudgetBytes)
}

// TestDiskMocks_RangeAllCached200Concurrent proves DiskMocks.RangeAll caches
// its finalized immutable entry slice across 200 concurrent callers under
// -race and clears it cleanly on ShrinkCaches and Close.
func TestDiskMocks_RangeAllCached200Concurrent(t *testing.T) {
	const (
		total   = 600
		callers = 200
	)
	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	for i := 0; i < total; i++ {
		mk := makeTestPoolHTTPMock(fmt.Sprintf("ra-%04d", i), "GET", "/same6000", "ok", base.Add(time.Duration(i)*time.Millisecond))
		require.NoError(t, disk.Add(mk))
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	var startGate sync.WaitGroup
	startGate.Add(1)
	var ready atomic.Int32
	var done sync.WaitGroup
	var errs atomic.Int32
	for i := 0; i < callers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Add(1)
			startGate.Wait()
			count := 0
			if err := disk.RangeAll(func(name string, _ func() (*models.Mock, error)) bool {
				if name != "" {
					count++
				}
				return true
			}); err != nil || count != total {
				errs.Add(1)
			}
		}()
	}
	for ready.Load() < callers {
		time.Sleep(time.Millisecond)
	}
	startGate.Done()
	done.Wait()
	require.Zero(t, errs.Load())

	disk.mu.Lock()
	require.Len(t, disk.allCache, total)
	require.Greater(t, disk.allCacheBytes, int64(0))
	disk.mu.Unlock()

	disk.ShrinkCaches()
	disk.mu.Lock()
	require.Nil(t, disk.allCache)
	require.Zero(t, disk.allCacheBytes)
	disk.mu.Unlock()
}
