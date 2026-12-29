package proxy

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makePGIdentityTestMock(name, sqlHash, payload string, ts time.Time, lifetime models.Lifetime) *models.Mock {
	metaLife := models.MetadataLifetimePerTest
	if lifetime == models.LifetimeSession {
		metaLife = models.MetadataLifetimeSession
	}
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.PostgresV3,
		Spec: models.MockSpec{
			Metadata: map[string]string{
				models.MetadataLifetimeKey: metaLife,
				"sql_hash":                 sqlHash,
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
			PostgresV3: &models.PostgresV3Spec{
				Type: models.PostgresV3TypeQuery,
				Query: &models.PostgresV3QuerySpec{
					SQLAstHash:    sqlHash,
					SQLNormalized: "SELECT payload FROM docs WHERE id = $1",
					InvocationID:  "0:" + name,
					Response: &models.PostgresV3Response{
						RowDescription: []models.PostgresV3ColumnDescriptor{
							{Name: "payload", TypeOID: 25},
						},
						Rows: []models.PostgresV3Cells{
							{{Value: payload}},
						},
						CommandComplete: "SELECT 1",
					},
				},
			},
		},
		TestModeInfo: models.TestModeInfo{Lifetime: lifetime},
	}
}

func pgPayloadOf(mk *models.Mock) (string, bool) {
	if mk == nil || mk.Spec.PostgresV3 == nil || mk.Spec.PostgresV3.Query == nil ||
		mk.Spec.PostgresV3.Query.Response == nil || len(mk.Spec.PostgresV3.Query.Response.Rows) == 0 ||
		len(mk.Spec.PostgresV3.Query.Response.Rows[0]) == 0 {
		return "", false
	}
	s, ok := mk.Spec.PostgresV3.Query.Response.Rows[0][0].Value.(string)
	return s, ok
}

func stripPGResponseCopy(mk *models.Mock) models.Mock {
	cp := *mk
	if cp.Spec.PostgresV3 != nil && cp.Spec.PostgresV3.Query != nil {
		pgCopy := *cp.Spec.PostgresV3
		qCopy := *pgCopy.Query
		qCopy.Response = nil
		pgCopy.Query = &qCopy
		cp.Spec.PostgresV3 = &pgCopy
	}
	return cp
}

func hasConsumedName(consumed []models.MockState, name string) bool {
	for _, st := range consumed {
		if st.Name == name {
			return true
		}
	}
	return false
}

func registerTestPGRequestKeys(t *testing.T) {
	t.Helper()
	models.RegisterRequestKeys(models.PostgresV3, func(m *models.Mock) []string {
		if m == nil {
			return nil
		}
		if h := m.Spec.Metadata["sql_hash"]; h != "" {
			return []string{"sql:" + h}
		}
		if m.Spec.PostgresV3 != nil && m.Spec.PostgresV3.Query != nil && m.Spec.PostgresV3.Query.SQLAstHash != "" {
			return []string{"sql:" + m.Spec.PostgresV3.Query.SQLAstHash}
		}
		return nil
	})
}

func TestPGIdentityOnlyAdmitted_FullAnswerAfterMarkMockAsUsed_200Callers(t *testing.T) {
	registerTestPGRequestKeys(t)
	const payloadBytes = 100 * 1024
	const callers = 200
	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	t.Run("exact_pool_window_resolve_off_heap", func(t *testing.T) {
		unregOpt := integrations.RegisterExactPoolRequestKeyKind(models.PostgresV3)
		defer unregOpt()

		disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
		require.NoError(t, err)
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)

		wantPayload := "EXACT-" + strings.Repeat("A", payloadBytes-6)
		require.Len(t, wantPayload, payloadBytes)
		target := makePGIdentityTestMock("pg-exact-100kb", "hash-exact-100kb", wantPayload, t0.Add(time.Second), models.LifetimePerTest)
		require.NoError(t, disk.Add(target))
		require.NoError(t, disk.Flush())
		disk.Finalize()

		mm := NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetRecordingSource(disk.RangeKeys)
		pw, err := NewExactPoolWindow(disk, 1, []string{target.Name}, false, t0, zap.NewNop())
		require.NoError(t, err)
		mm.SetExactPoolWindow(pw)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
		mm.ServeExactPool(models.PoolKeyNone, []string{target.Name})

		// Mark off-heap recording used via ExactPoolWindow.ResolveOffHeap.
		require.True(t, mm.MarkMockAsUsed(stripPGResponseCopy(target)))

		st := mm.exact.outside.cur.Load()
		require.NotNil(t, st)
		stagedIdentity := st.lookupStaged(target.Name)
		require.NotNil(t, stagedIdentity)
		require.Nil(t, stagedIdentity.Spec.PostgresV3.Query.Response, "st.admitted must store an identity-only PG copy without Query.Response")
		require.Nil(t, st.lookupStagedFull(target.Name), "lookupStagedFull must skip identity-only PG entries")
		require.True(t, hasConsumedName(mm.GetConsumedMocks(), target.Name), "GetConsumedMocks must include the consumed mock")

		keys := models.RequestKeys(target)
		require.NotEmpty(t, keys)

		var wg sync.WaitGroup
		errCh := make(chan error, callers*3)
		for g := 0; g < callers; g++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()

				// 1. LoadWindowMockByName (mockmanager.go loadWindowMockByNameIn)
				loaded, lerr := mm.LoadWindowMockByName(models.PostgresV3, target.Name)
				if lerr != nil {
					errCh <- fmt.Errorf("caller %d LoadWindowMockByName err: %w", idx, lerr)
					return
				}
				got, ok := pgPayloadOf(loaded)
				if !ok || len(got) != payloadBytes || got != wantPayload {
					errCh <- fmt.Errorf("caller %d LoadWindowMockByName got len=%d ok=%v, want %d", idx, len(got), ok, payloadBytes)
					return
				}

				// 2. RangeRecordedSetByKeys (app_start_disk.go lookupLiveMockByName)
				var sawFull bool
				usedIdx, rerr := mm.RangeRecordedSetByKeys(mm, models.PostgresV3, keys, func(name string, load func() (*models.Mock, error)) bool {
					if name != target.Name {
						return true
					}
					mk, derr := load()
					if derr != nil {
						errCh <- fmt.Errorf("caller %d RangeRecordedSetByKeys load err: %w", idx, derr)
						return false
					}
					p, pok := pgPayloadOf(mk)
					if pok && len(p) == payloadBytes && p == wantPayload {
						sawFull = true
					}
					return false
				})
				if rerr != nil || !usedIdx || !sawFull {
					errCh <- fmt.Errorf("caller %d RangeRecordedSetByKeys usedIdx=%v sawFull=%v err=%v", idx, usedIdx, sawFull, rerr)
					return
				}

				// 3. Concurrent repeat MarkMockAsUsed must keep succeeding cleanly under -race.
				if !mm.MarkMockAsUsed(stripPGResponseCopy(target)) {
					errCh <- fmt.Errorf("caller %d repeat MarkMockAsUsed returned false", idx)
				}
			}(g)
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}
		require.True(t, hasConsumedName(mm.GetConsumedMocks(), target.Name), "GetConsumedMocks must remain unchanged after 200 concurrent loads")
	})

	t.Run("unfiltered_window_decode_off_heap_meta_and_app_start", func(t *testing.T) {
		disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
		require.NoError(t, err)
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)

		// Add filler session mocks first so target stays strictly off-heap in UnfilteredWindow.
		fillerPayload := strings.Repeat("F", 16*1024)
		for i := 0; i < 8; i++ {
			f := makePGIdentityTestMock(fmt.Sprintf("pg-filler-%02d", i), fmt.Sprintf("hash-filler-%02d", i), fillerPayload, t0.Add(time.Duration(i)*time.Millisecond), models.LifetimeSession)
			require.NoError(t, disk.Add(f))
		}
		wantPayload := "UNFIL-" + strings.Repeat("B", payloadBytes-6)
		require.Len(t, wantPayload, payloadBytes)
		target := makePGIdentityTestMock("pg-unfiltered-100kb", "hash-unfiltered-100kb", wantPayload, t0.Add(time.Second), models.LifetimeSession)
		require.NoError(t, disk.Add(target))
		require.NoError(t, disk.Flush())
		disk.Finalize()

		win, err := NewUnfilteredWindow(disk, 32<<10, nil, zap.NewNop())
		require.NoError(t, err)

		mm := NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(mm.Close)
		mm.ResetForReplaySession()
		mm.ArmSetFence()
		mm.SetExactMatching(true)
		mm.SetUnfilteredWindow(win)
		mm.SeedStartupCutoff(t0.Add(10 * time.Second))
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetRecordingSource(disk.RangeKeys)
		mm.SetAppStartRecordingSource(disk.RangeKeys)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
		mm.ServeExactPool(models.PoolKeyNone, nil)

		// Confirm target is strictly off-heap (not resident in startup/unfiltered pool).
		pool, _, ok := integrations.OutsideTestPool(mm, models.PostgresV3)
		require.True(t, ok)
		for _, mk := range pool {
			require.NotEqual(t, target.Name, mk.Name, "target must start off-heap outside the UnfilteredWindow budget")
		}

		// Mark off-heap recording used via UnfilteredWindow DecodeOffHeapMeta door.
		require.True(t, mm.MarkMockAsUsed(stripPGResponseCopy(target)))

		st := mm.exact.outside.cur.Load()
		require.NotNil(t, st)
		stagedIdentity := st.lookupStaged(target.Name)
		require.NotNil(t, stagedIdentity)
		require.Nil(t, stagedIdentity.Spec.PostgresV3.Query.Response, "st.admitted must store an identity-only PG copy without Query.Response")
		require.Nil(t, st.lookupStagedFull(target.Name), "lookupStagedFull must skip identity-only PG entries")
		require.True(t, hasConsumedName(mm.GetConsumedMocks(), target.Name), "GetConsumedMocks must include the consumed mock")

		keys := models.RequestKeys(target)
		require.NotEmpty(t, keys)

		var wg sync.WaitGroup
		errCh := make(chan error, callers*3)
		for g := 0; g < callers; g++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()

				// 1. LoadWindowMockByName (mockmanager.go loadWindowMockByNameIn)
				loaded, lerr := mm.LoadWindowMockByName(models.PostgresV3, target.Name)
				if lerr != nil {
					errCh <- fmt.Errorf("caller %d LoadWindowMockByName err: %w", idx, lerr)
					return
				}
				got, ok := pgPayloadOf(loaded)
				if !ok || len(got) != payloadBytes || got != wantPayload {
					errCh <- fmt.Errorf("caller %d LoadWindowMockByName got len=%d ok=%v, want %d", idx, len(got), ok, payloadBytes)
					return
				}

				// 2. RangeAppStartByKeys (app_start_disk.go lookupResident)
				var sawAppStart bool
				usedApp, aerr := mm.RangeAppStartByKeys(mm, models.PostgresV3, keys, func(name string, load func() (*models.Mock, error)) bool {
					if name != target.Name {
						return true
					}
					mk, derr := load()
					if derr != nil {
						errCh <- fmt.Errorf("caller %d RangeAppStartByKeys load err: %w", idx, derr)
						return false
					}
					p, pok := pgPayloadOf(mk)
					if pok && len(p) == payloadBytes && p == wantPayload {
						sawAppStart = true
					}
					return false
				})
				if aerr != nil || !usedApp || !sawAppStart {
					errCh <- fmt.Errorf("caller %d RangeAppStartByKeys usedApp=%v sawAppStart=%v err=%v", idx, usedApp, sawAppStart, aerr)
					return
				}

				// 3. RangeRecordedSetByKeys (app_start_disk.go lookupLiveMockByName)
				var sawRecSet bool
				usedSet, rerr := mm.RangeRecordedSetByKeys(mm, models.PostgresV3, keys, func(name string, load func() (*models.Mock, error)) bool {
					if name != target.Name {
						return true
					}
					mk, derr := load()
					if derr != nil {
						errCh <- fmt.Errorf("caller %d RangeRecordedSetByKeys load err: %w", idx, derr)
						return false
					}
					p, pok := pgPayloadOf(mk)
					if pok && len(p) == payloadBytes && p == wantPayload {
						sawRecSet = true
					}
					return false
				})
				if rerr != nil || !usedSet || !sawRecSet {
					errCh <- fmt.Errorf("caller %d RangeRecordedSetByKeys usedSet=%v sawRecSet=%v err=%v", idx, usedSet, sawRecSet, rerr)
					return
				}
				// 3. Concurrent repeat MarkMockAsUsed must keep succeeding cleanly under -race.
				if !mm.MarkMockAsUsed(stripPGResponseCopy(target)) {
					errCh <- fmt.Errorf("caller %d repeat MarkMockAsUsed returned false", idx)
				}
			}(g)
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}
		require.True(t, hasConsumedName(mm.GetConsumedMocks(), target.Name), "GetConsumedMocks must remain unchanged after 200 concurrent app-start loads")
	})

	t.Run("non_pg_kind_keeps_full_admitted_entry", func(t *testing.T) {
		registerTestHTTPExtractor(t)

		disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
		require.NoError(t, err)
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		mk := makeTestPoolHTTPMock("http-offheap-01", "GET", "/keep-full", "", t0.Add(time.Second))
		require.NoError(t, disk.Add(mk))
		require.NoError(t, disk.Flush())
		disk.Finalize()

		mm := NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		pw, err := NewExactPoolWindow(disk, 1, []string{mk.Name}, false, t0, zap.NewNop())
		require.NoError(t, err)
		mm.SetExactPoolWindow(pw)
		mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
		mm.ServeExactPool(models.PoolKeyNone, []string{mk.Name})

		require.True(t, mm.MarkMockAsUsed(*mk))
		st := mm.exact.outside.cur.Load()
		require.NotNil(t, st)
		full := st.lookupStagedFull(mk.Name)
		require.NotNil(t, full, "non-PostgresV3 mocks must stay non-identityOnly in st.admitted")
		require.NotNil(t, full.Spec.HTTPResp)
		require.Equal(t, "resp-"+mk.Name, full.Spec.HTTPResp.Body)
	})
}

func TestPGIdentityOnlyAdmitted_4096x100KB_LiveHeapBounded(t *testing.T) {
	registerTestPGRequestKeys(t)
	unregOpt := integrations.RegisterExactPoolRequestKeyKind(models.PostgresV3)
	defer unregOpt()

	const total = 4096
	const payloadBytes = 100 * 1024
	const maxLiveHeapDeltaBytes = 32 << 20 // 32 MiB (was ~426 MiB before identity-only PG copies)

	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)

	pad := strings.Repeat("X", payloadBytes-16)
	poolNames := make([]string, 0, total)
	stubs := make([]models.Mock, 0, total)
	for i := 0; i < total; i++ {
		nm := fmt.Sprintf("pg-f2-%04d", i)
		payload := fmt.Sprintf("ROW-%04d-%07d", i, i) + pad
		mk := makePGIdentityTestMock(nm, fmt.Sprintf("hash-f2-%04d", i), payload, t0.Add(time.Duration(i+1)*time.Millisecond), models.LifetimePerTest)
		require.NoError(t, disk.Add(mk))
		poolNames = append(poolNames, nm)
		stub := stripPGResponseCopy(mk)
		stub.TestModeInfo.ID = i
		stubs = append(stubs, stub)
	}
	require.NoError(t, disk.Flush())
	disk.Finalize()

	mm := NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	pw, err := NewExactPoolWindow(disk, 8<<20, poolNames, false, t0, zap.NewNop())
	require.NoError(t, err)
	mm.SetExactPoolWindow(pw)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolNames)

	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := range stubs {
		require.True(t, mm.MarkMockAsUsed(stubs[i]), "MarkMockAsUsed failed at index %d", i)
	}

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var delta int64
	if after.HeapAlloc > before.HeapAlloc {
		delta = int64(after.HeapAlloc - before.HeapAlloc)
	}
	consumed := mm.GetConsumedMocks()
	t.Logf("PG_IDENTITY_ONLY_4096x100KB before_mb=%.1f after_mb=%.1f delta_mb=%.1f consumed=%d",
		float64(before.HeapAlloc)/(1024*1024),
		float64(after.HeapAlloc)/(1024*1024),
		float64(delta)/(1024*1024),
		len(consumed))

	require.LessOrEqual(t, delta, int64(maxLiveHeapDeltaBytes),
		"live heap delta %.1f MiB exceeded %d MiB cap", float64(delta)/(1024*1024), maxLiveHeapDeltaBytes>>20)
	require.Len(t, consumed, total)

	// Spot-check that LoadWindowMockByName still returns full 100 KB answers from disk.
	for _, idx := range []int{0, 1, 511, 2048, 4095} {
		nm := fmt.Sprintf("pg-f2-%04d", idx)
		loaded, lerr := mm.LoadWindowMockByName(models.PostgresV3, nm)
		require.NoError(t, lerr)
		got, ok := pgPayloadOf(loaded)
		require.True(t, ok, "spot-check %s missing payload", nm)
		require.Len(t, got, payloadBytes, "spot-check %s payload truncated", nm)
		require.True(t, strings.HasPrefix(got, fmt.Sprintf("ROW-%04d-", idx)))
	}
}
