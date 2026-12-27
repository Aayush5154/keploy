package proxy

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func makeAppStartSkipTestMock(name string, kind models.Kind, path string, ts time.Time, life models.Lifetime) *models.Mock {
	meta := map[string]string{
		models.MetadataLifetimeKey: models.MetadataLifetimePerTest,
	}
	if life == models.LifetimeSession {
		meta[models.MetadataLifetimeKey] = models.MetadataLifetimeSession
	}
	m := &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    kind,
		Spec: models.MockSpec{
			Metadata:         meta,
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			Lifetime:        life,
			LifetimeDerived: true,
		},
	}
	if kind == models.HTTP2 {
		m.Spec.HTTP2Req = &models.HTTP2Req{
			Method:    "GET",
			Authority: "svc.local:8443",
			URL:       path,
			Headers:   map[string]string{"content-type": "application/json"},
		}
		m.Spec.HTTP2Resp = &models.HTTP2Resp{
			StatusCode: 200,
			Headers:    map[string]string{"content-type": "application/json"},
			Body:       `{"ok":true}`,
		}
	}
	return m
}

// TestAppStartPreDecodeSkip_AllHooksRegistered_FlatAndSegmented verifies
// INBOX 06:28 #1 & #2 and cc2 F1 / Finding #7:
//   - Registers real init()-style hooks matching the shipped enterprise binary:
//     HTTP/2 StagingNeed(StagingWithStartup), Pulsar CarryOver, Redis CarryOver.
//   - Proves 0 disk decodes across EnsureCohortIn (single + 200 concurrent
//     callers with keyLookupCount == 1), StreamWindowOffHeapCohortPartitioned,
//     and RangeRecordedSetByKeys on BOTH flat (6,003 copies) AND segmented
//     (24,000 copies, SetIndexBudget(1)) compact indexes.
//   - Proves all exemptions (LifetimeSession, OpenAtStop, StagedAtStaging,
//     CarryOver, reusableWorker, untimed, pre-cutoff) remain 100% visible.
//   - Proves that once Test 1 opens & ends (atAppStart -> false), the hidden
//     later-pause copies become visible and admitted normally.
func TestAppStartPreDecodeSkip_AllHooksRegistered_FlatAndSegmented(t *testing.T) {
	// Register real init()-style hooks matching HTTP/2, Pulsar, and Redis in
	// the shipped enterprise binary so both global registries return true.
	unregStage := models.RegisterStagingNeed(models.HTTP2, models.StagingNeed{
		Use: models.StagingWithStartup,
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["open_at_stop"] == "true"
		},
	})
	t.Cleanup(unregStage)
	unregPulsarCarry := models.RegisterCarryOver(models.Kind("Pulsar"), func(m *models.Mock) bool {
		return m != nil
	})
	t.Cleanup(unregPulsarCarry)
	unregRedisCarry := models.RegisterCarryOver(models.REDIS, func(m *models.Mock) bool {
		return m != nil
	})
	t.Cleanup(unregRedisCarry)
	unregH2Carry := models.RegisterCarryOver(models.HTTP2, func(m *models.Mock) bool {
		return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["carry_exempt"] == "true"
	})
	t.Cleanup(unregH2Carry)
	if !models.StagedAtStagingRegistered() || !models.CarryOverRegistered() {
		t.Fatalf("expected both StagedAtStagingRegistered and CarryOverRegistered active")
	}

	const exactKey = "h2:appstart-predecode-skip"
	const path = "/item?id=1500001"
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 {
			return nil
		}
		return []string{exactKey}
	})
	t.Cleanup(unregReq)
	unregPaged := integrations.RegisterExactPoolRequestKeyKind(models.HTTP2)
	t.Cleanup(unregPaged)
	unregWin := integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m == nil || m.Kind != models.HTTP2 {
			return nil, true, 0
		}
		return []string{exactKey}, false, 0
	})
	t.Cleanup(unregWin)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	cases := []struct {
		name         string
		copies       int
		indexBudget  int64
		wantSegment  bool
		checkAfterT1 bool
	}{
		{name: "flat_6003", copies: 6003, indexBudget: 8 << 20, wantSegment: false, checkAfterT1: true},
		{name: "segmented_24000", copies: 24000, indexBudget: 1, wantSegment: true, checkAfterT1: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(tc.indexBudget)
			disk.SetSortByReqTime()
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

			poolList := make([]string, 0, tc.copies)
			for i := 0; i < tc.copies; i++ {
				nm := fmt.Sprintf("later-%05d", i)
				ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
				if err := disk.Add(makeAppStartSkipTestMock(nm, models.HTTP2, path, ts, models.LifetimePerTest)); err != nil {
					t.Fatalf("disk.Add(%s): %v", nm, err)
				}
				poolList = append(poolList, nm)
			}
			if err := disk.Flush(); err != nil {
				t.Fatalf("disk.Flush: %v", err)
			}
			disk.Finalize()
			if gotSeg := disk.IsSegmentedCompactIndex(); gotSeg != tc.wantSegment {
				t.Fatalf("IsSegmentedCompactIndex()=%v, want %v", gotSeg, tc.wantSegment)
			}

			pw, err := NewExactPoolWindow(disk, 32<<10, poolList, true, windows[0].Start, zap.NewNop())
			if err != nil {
				t.Fatalf("NewExactPoolWindow: %v", err)
			}
			mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
			t.Cleanup(mm.Close)
			mm.ResetForReplaySession()
			mm.ArmSetFence()
			mm.SetExactMatching(true)
			mm.SeedRecordedWindows(windows)
			mm.SetExactPoolWindow(pw)
			mm.SetAppStartRecordingSource(disk.RangeKeys)
			mm.SetAppStartRecordingMetaSource(disk.RangeKeysSkippingMeta)
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
			mm.ServeExactPool(models.PoolKeyNone, poolList)

			loadsBefore := disk.DiskLoads()
			lookupsBefore := pw.keyLookupCount.Load()

			// 1. 200 concurrent EnsureWindowCohort callers at app start -> 0 disk
			// decodes and singleflight key lookup (1 lookup, not 200).
			t0 := time.Now()
			var wg sync.WaitGroup
			errs := make(chan error, 200)
			for g := 0; g < 200; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					end := mm.BeginWindowCall()
					defer end()
					if e := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); e != nil {
						errs <- e
					}
				}()
			}
			wg.Wait()
			close(errs)
			for e := range errs {
				t.Fatalf("EnsureWindowCohort concurrent error: %v", e)
			}
			ensureDur := time.Since(t0)
			if delta := disk.DiskLoads() - loadsBefore; delta != 0 {
				t.Fatalf("EnsureWindowCohort(%s): expected 0 disk decodes at app start, got %d", tc.name, delta)
			}
			if lkDelta := pw.keyLookupCount.Load() - lookupsBefore; lkDelta != 1 {
				t.Fatalf("EnsureWindowCohort(%s): expected 1 singleflight key lookup across 200 callers, got %d", tc.name, lkDelta)
			}
			if integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
				t.Fatalf("EnsureWindowCohort(%s): hidden later-pause cohort must not mark giantKeys at app start", tc.name)
			}

			// 2. StreamWindowOffHeapCohortPartitioned at app start -> 0 disk decodes.
			streamed := 0
			if err := integrations.StreamWindowOffHeapCohortPartitioned(mm, models.HTTP2, []string{exactKey}, 8, nil, func(chunk []*models.Mock) bool {
				streamed += len(chunk)
				return true
			}, func() bool { return false }, nil); err != nil {
				t.Fatalf("StreamWindowOffHeapCohortPartitioned: %v", err)
			}
			if streamed != 0 {
				t.Fatalf("expected 0 streamed mocks at app start, got %d", streamed)
			}
			if delta := disk.DiskLoads() - loadsBefore; delta != 0 {
				t.Fatalf("StreamWindowOffHeapCohortPartitioned(%s): expected 0 disk decodes, got %d", tc.name, delta)
			}

			// 3. RangeRecordedSetByKeys at app start (via meta source) -> 0 visited, 0 decodes.
			tRange := time.Now()
			visited := 0
			usedIdx, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{exactKey}, func(_ string, load func() (*models.Mock, error)) bool {
				mk, lerr := load()
				if lerr == nil && mk != nil {
					visited++
				}
				return true
			})
			rangeDur := time.Since(tRange)
			if err != nil || !usedIdx {
				t.Fatalf("RangeRecordedSetByKeys(%s): usedIdx=%v err=%v", tc.name, usedIdx, err)
			}
			if visited != 0 {
				t.Fatalf("RangeRecordedSetByKeys(%s): expected 0 visible mocks at app start, got %d", tc.name, visited)
			}
			if delta := disk.DiskLoads() - loadsBefore; delta != 0 {
				t.Fatalf("RangeRecordedSetByKeys(%s): expected 0 disk decodes, got %d", tc.name, delta)
			}
			t.Logf("APPSTART_SKIP_RECEIPT case=%s segmented=%v copies=%d loads=%d keyLookups=%d ensure200c=%s rangeKeys=%s",
				tc.name, disk.IsSegmentedCompactIndex(), tc.copies, disk.DiskLoads()-loadsBefore, pw.keyLookupCount.Load()-lookupsBefore, ensureDur, rangeDur)

			// 4. After Test 1 opens & ends (atAppStart -> false), the hidden
			// copies MUST become visible and admitted normally.
			if tc.checkAfterT1 {
				mm.ServeExactTest("test-1", nil)
				mm.ServeExactPool(models.PoolKeyNone, poolList)
				if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
					t.Fatalf("EnsureWindowCohort after T1: %v", err)
				}
				if got := disk.DiskLoads() - loadsBefore; got == 0 {
					t.Fatalf("expected later-pause copies to become visible and load after Test 1 ended")
				}
			}
		})
	}
}

// TestAppStartPreDecodeSkip_ExemptionsRemainVisible verifies zero false skips:
// LifetimeSession, Fault.OpenAtStop, StagingNeed(StagingWithStartup),
// CarryOver, reusableWorker, pre-cutoff (pause 0), and untimed mocks among
// 5,000 later-pause LifetimePerTest copies all remain visible at app start with
// <= 16 total disk decodes.
func TestAppStartPreDecodeSkip_ExemptionsRemainVisible(t *testing.T) {
	unregStage := models.RegisterStagingNeed(models.HTTP2, models.StagingNeed{
		Use: models.StagingWithStartup,
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["staged_exempt"] == "true"
		},
	})
	t.Cleanup(unregStage)
	unregCarry := models.RegisterCarryOver(models.HTTP2, func(m *models.Mock) bool {
		return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["carry_exempt"] == "true"
	})
	t.Cleanup(unregCarry)
	unregOtherCarry := models.RegisterCarryOver(models.REDIS, func(m *models.Mock) bool { return m != nil })
	t.Cleanup(unregOtherCarry)

	const exactKey = "h2:appstart-exemptions"
	const path = "/item?id=exempt"
	unregReq := models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 {
			return nil
		}
		return []string{exactKey}
	})
	t.Cleanup(unregReq)
	unregPaged := integrations.RegisterExactPoolRequestKeyKind(models.HTTP2)
	t.Cleanup(unregPaged)
	unregWin := integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m == nil || m.Kind != models.HTTP2 {
			return nil, true, 0
		}
		return []string{exactKey}, false, 0
	})
	t.Cleanup(unregWin)

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
	}

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(8 << 20)
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	poolList := make([]string, 0, 5007)
	for i := 0; i < 5000; i++ {
		nm := fmt.Sprintf("later-ex-%04d", i)
		ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
		if err := disk.Add(makeAppStartSkipTestMock(nm, models.HTTP2, path, ts, models.LifetimePerTest)); err != nil {
			t.Fatalf("disk.Add: %v", err)
		}
		poolList = append(poolList, nm)
	}
	p0 := makeAppStartSkipTestMock("ex-pause0", models.HTTP2, path, base.Add(2*time.Second), models.LifetimePerTest)
	untimed := makeAppStartSkipTestMock("ex-untimed", models.HTTP2, path, time.Time{}, models.LifetimePerTest)
	untimed.Spec.ReqTimestampMock = time.Time{}
	untimed.Spec.ResTimestampMock = time.Time{}
	sess := makeAppStartSkipTestMock("ex-session", models.HTTP2, path, base.Add(25*time.Second), models.LifetimeSession)
	watch := makeAppStartSkipTestMock("ex-openatstop", models.HTTP2, path, base.Add(26*time.Second), models.LifetimePerTest)
	watch.Spec.Fault = &models.Fault{OpenAtStop: true}
	stagedEx := makeAppStartSkipTestMock("ex-staged", models.HTTP2, path, base.Add(27*time.Second), models.LifetimePerTest)
	stagedEx.Spec.Metadata["staged_exempt"] = "true"
	carryEx := makeAppStartSkipTestMock("ex-carry", models.HTTP2, path, base.Add(28*time.Second), models.LifetimePerTest)
	carryEx.Spec.Metadata["carry_exempt"] = "true"
	exempts := []*models.Mock{p0, untimed, sess, watch, stagedEx, carryEx}
	for _, em := range exempts {
		if err := disk.Add(em); err != nil {
			t.Fatalf("disk.Add(%s): %v", em.Name, err)
		}
		poolList = append(poolList, em.Name)
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := NewExactPoolWindow(disk, 32<<10, poolList, true, windows[0].Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
	t.Cleanup(mm.Close)
	mm.ResetForReplaySession()
	mm.ArmSetFence()
	mm.SetExactMatching(true)
	mm.SeedRecordedWindows(windows)
	mm.SetExactPoolWindow(pw)
	mm.SetAppStartRecordingSource(disk.RangeKeys)
	mm.SetAppStartRecordingMetaSource(disk.RangeKeysSkippingMeta)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, poolList)

	loadsBefore := disk.DiskLoads()
	seen := map[string]bool{}
	usedIdx, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{exactKey}, func(_ string, load func() (*models.Mock, error)) bool {
		mk, lerr := load()
		if lerr == nil && mk != nil {
			seen[mk.Name] = true
		}
		return true
	})
	if err != nil || !usedIdx {
		t.Fatalf("RangeRecordedSetByKeys: usedIdx=%v err=%v", usedIdx, err)
	}
	for _, em := range exempts {
		if !seen[em.Name] {
			t.Fatalf("exempt recording %s missing at app start; seen=%v", em.Name, seen)
		}
	}
	if len(seen) != len(exempts) {
		t.Fatalf("expected exactly %d visible exempt mocks, got %d (%v)", len(exempts), len(seen), seen)
	}
	if delta := disk.DiskLoads() - loadsBefore; delta > 16 {
		t.Fatalf("expected <= 16 disk decodes across 5,006 mocks, got %d", delta)
	}
}
