package proxy

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/fastpathtest"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

type appStartParityRecord struct {
	spec fastpathtest.RecordSpec
	mock *models.Mock
	key  string
}

type appStartParityCall struct {
	spec fastpathtest.CallSpec
	key  string
}

// TestAppStartPreDecodeSkip_FastPathTest_AllThreeDoors_FlatAndSegmented closes
// cc2 strict + mem B1 (Q17) and Q20:
//   - Runs fastpathtest.CompareWithOptions comparing pre-decode skip ON vs OFF
//     across sizes {1, 2, 64, 65, 300}, all 3 usage states, and all 4 lifecycle
//     phases (start, inside_test, between_tests, next_test_open) on BOTH flat
//     and segmented (SetIndexBudget(1)) compact indexes.
//   - Mixes startup, later-pause, untimed, LifetimeSession, Fault.OpenAtStop,
//     StagedAtStaging, CarryOver, reusableWorker, and ProtocolPhase recordings
//     with HTTP/2, Pulsar, and Redis init()-style hooks active.
//   - Exercises all 3 doors (EnsureWindowCohort, StreamWindowOffHeapCohortPartitioned,
//     RangeRecordedSetByKeys) and compares exact Name, Refused, and MarkedUsed.
//   - Also runs explicit A, A, B parity at app start and in the next pause (Q20).
func TestAppStartPreDecodeSkip_FastPathTest_AllThreeDoors_FlatAndSegmented(t *testing.T) {
	t.Cleanup(func() { testDisableAppStartPreDecodeSkip.Store(false) })

	t.Cleanup(models.RegisterStagingNeed(models.HTTP2, models.StagingNeed{
		Use: models.StagingWithStartup,
		Match: func(m *models.Mock) bool {
			return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["staged_exempt"] == "true"
		},
	}))
	t.Cleanup(models.RegisterCarryOver(models.Kind("Pulsar"), func(m *models.Mock) bool { return m != nil }))
	t.Cleanup(models.RegisterCarryOver(models.REDIS, func(m *models.Mock) bool { return m != nil }))
	t.Cleanup(models.RegisterCarryOver(models.HTTP2, func(m *models.Mock) bool {
		return m != nil && m.Spec.Metadata != nil && m.Spec.Metadata["carry_exempt"] == "true"
	}))

	keyOf := func(group int) string { return fmt.Sprintf("h2:parity:g%d", group%4) }
	t.Cleanup(models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil
		}
		return []string{m.Spec.HTTP2Req.URL}
	}))
	t.Cleanup(integrations.RegisterExactPoolRequestKeyKind(models.HTTP2))
	t.Cleanup(integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m == nil || m.Kind != models.HTTP2 || m.Spec.HTTP2Req == nil {
			return nil, true, 0
		}
		return []string{m.Spec.HTTP2Req.URL}, false, 0
	}))

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{TestCase: "test-2", Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	gen := fastpathtest.GeneratorFunc[appStartParityRecord, appStartParityCall]{
		Record: func(spec fastpathtest.RecordSpec) appStartParityRecord {
			k := keyOf(spec.Group)
			var ts time.Time
			switch spec.Owner {
			case fastpathtest.PhaseStart:
				ts = base.Add(2*time.Second + time.Duration(spec.Group)*time.Millisecond)
			case fastpathtest.PhaseInsideTest:
				ts = base.Add(12*time.Second + time.Duration(spec.Group)*time.Millisecond)
			case fastpathtest.PhaseBetweenTests:
				ts = base.Add(22*time.Second + time.Duration(spec.Group)*time.Millisecond)
			default:
				ts = base.Add(32*time.Second + time.Duration(spec.Group)*time.Millisecond)
			}
			life := models.LifetimePerTest
			m := makeAppStartSkipTestMock(spec.Name, models.HTTP2, k, ts, life)
			// Deterministically mix every exemption flavor across later-pause
			// and non-startup recordings.
			var h uint32
			for i := 0; i < len(spec.Name); i++ {
				h = h*31 + uint32(spec.Name[i])
			}
			switch h % 11 {
			case 0:
				m.TestModeInfo.Lifetime = models.LifetimeSession
				m.Spec.Metadata[models.MetadataLifetimeKey] = models.MetadataLifetimeSession
			case 1:
				m.Spec.Fault = &models.Fault{OpenAtStop: true}
			case 2:
				m.Spec.Metadata["staged_exempt"] = "true"
			case 3:
				m.Spec.Metadata["carry_exempt"] = "true"
			case 4:
				m.Spec.ReqTimestampMock = time.Time{}
				m.Spec.ResTimestampMock = time.Time{}
			case 5:
				delete(m.Spec.Metadata, models.MetadataLifetimeKey)
				m.Spec.Metadata["type"] = "config"
			}
			return appStartParityRecord{spec: spec, mock: m, key: k}
		},
		Call: func(spec fastpathtest.CallSpec) appStartParityCall {
			k := keyOf(spec.Group)
			if spec.Kind == "unknown" || spec.Kind == "missing" {
				k = "h2:parity:never-recorded"
			}
			return appStartParityCall{spec: spec, key: k}
		},
	}

	buildMatcher := func(indexBudget int64, enableSkip bool) fastpathtest.Matcher[appStartParityRecord, appStartParityCall] {
		return func(records []appStartParityRecord) fastpathtest.Runner[appStartParityCall] {
			disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(indexBudget)
			disk.SetSortByReqTime()
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

			poolList := make([]string, 0, len(records))
			workers := make([]string, 0, len(records)/8+1)
			usedSet := make(map[string]bool)
			for i, rec := range records {
				cp := *rec.mock
				if err := disk.Add(&cp); err != nil {
					t.Fatalf("disk.Add: %v", err)
				}
				poolList = append(poolList, cp.Name)
				if i%9 == 0 {
					workers = append(workers, cp.Name)
				}
				if rec.spec.Used {
					usedSet[cp.Name] = true
				}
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
			mm.SetRecordingSource(disk.RangeKeys)
			mm.SetAppStartRecordingSource(disk.RangeKeys)
			if enableSkip {
				mm.SetAppStartRecordingMetaSource(disk.RangeKeysSkippingMeta)
			}
			if len(workers) > 0 {
				mm.ServeExactWorkerReusable(workers, workers)
			}
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
			mm.ServeExactPool(models.PoolKeyNone, poolList)

			curPhase := fastpathtest.PhaseStart
			curTest := ""
			ensurePhase := func(phase fastpathtest.Phase, testID string) {
				if phase == curPhase && testID == curTest {
					return
				}
				switch phase {
				case fastpathtest.PhaseStart:
					// Re-enter app-start only on fresh runner; cross-phase
					// transitions are forward in lifecycle.
					if curPhase != fastpathtest.PhaseStart {
						mm.ServeExactPool(models.PoolKeyNone, poolList)
					}
				case fastpathtest.PhaseInsideTest:
					tid := testID
					if tid == "" {
						tid = "test-1"
					}
					mm.ServeExactTest(tid, nil)
				case fastpathtest.PhaseBetweenTests:
					mm.ServeExactTest("test-1", nil)
					mm.ServeExactPool(models.PoolKeyNone, poolList)
				case fastpathtest.PhaseNextTestOpen:
					tid := testID
					if tid == "" {
						tid = "test-2"
					}
					mm.ServeExactTest(tid, nil)
				}
				curPhase = phase
				curTest = testID
			}

			return fastpathtest.RunnerFunc[appStartParityCall](func(phase fastpathtest.Phase, testID string, call appStartParityCall) fastpathtest.Outcome {
				testDisableAppStartPreDecodeSkip.Store(!enableSkip)
				defer testDisableAppStartPreDecodeSkip.Store(false)

				ensurePhase(phase, testID)
				end := mm.BeginWindowCall()
				defer end()

				// Door 1: EnsureWindowCohort loader.
				if err := integrations.EnsureWindowCohort(mm, models.HTTP2, call.key); err != nil {
					t.Fatalf("EnsureWindowCohort: %v", err)
				}

				// Door 2: StreamWindowOffHeapCohortPartitioned stream.
				var streamedNames []string
				if err := integrations.StreamWindowOffHeapCohortPartitioned(mm, models.HTTP2, []string{call.key}, 8, nil, func(chunk []*models.Mock) bool {
					for _, mk := range chunk {
						if mk != nil {
							streamedNames = append(streamedNames, mk.Name)
						}
					}
					return true
				}, func() bool { return false }, nil); err != nil {
					t.Fatalf("StreamWindowOffHeapCohortPartitioned: %v", err)
				}

				// Door 3: RangeRecordedSetByKeys keyed walk.
				var picked string
				if _, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{call.key}, func(name string, load func() (*models.Mock, error)) bool {
					mk, lerr := load()
					if lerr != nil || mk == nil {
						return true
					}
					if !usedSet[mk.Name] {
						picked = mk.Name
						return false
					}
					return true
				}); err != nil {
					t.Fatalf("RangeRecordedSetByKeys: %v", err)
				}
				if picked == "" {
					for _, nm := range streamedNames {
						if !usedSet[nm] {
							picked = nm
							break
						}
					}
				}
				if picked == "" {
					return fastpathtest.Outcome{Refused: true}
				}
				usedSet[picked] = true
				usedList := make([]string, 0, len(usedSet))
				for nm := range usedSet {
					usedList = append(usedList, nm)
				}
				sort.Strings(usedList)
				return fastpathtest.Outcome{
					Name:       picked,
					Refused:    false,
					MarkedUsed: usedList,
				}
			})
		}
	}

	for _, idxCase := range []struct {
		name   string
		budget int64
	}{
		{name: "flat", budget: 8 << 20},
		{name: "segmented", budget: 1},
	} {
		t.Run(idxCase.name, func(t *testing.T) {
			fastpathtest.CompareWithOptions(
				t,
				buildMatcher(idxCase.budget, true),
				buildMatcher(idxCase.budget, false),
				gen,
				fastpathtest.Options{
					Sizes:      []int{1, 2, 64, 65, 300},
					TotalCalls: 1800,
					Seed:       20261227,
				},
			)
		})
	}

	// Q20 explicit A, A, B row at app start and in the next pause:
	// A1 (startup), B1 (startup), A2 (later pause) -> at app start:
	//   A -> A1, A -> Refused (never steals B1), B -> B1 (ON == OFF);
	// after Test 1 (next pause):
	//   A -> A2 (later-pause A now visible, ON == OFF).
	t.Run("Q20_AAB_AppStart_And_NextPause", func(t *testing.T) {
		runAAB := func(enableSkip bool) []string {
			testDisableAppStartPreDecodeSkip.Store(!enableSkip)
			defer testDisableAppStartPreDecodeSkip.Store(false)

			disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = disk.Close() }()
			disk.SetIndexBudget(8 << 20)
			disk.SetSortByReqTime()
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

			mA1 := makeAppStartSkipTestMock("rec-A1", models.HTTP2, "keyA", base.Add(2*time.Second), models.LifetimePerTest)
			mB1 := makeAppStartSkipTestMock("rec-B1", models.HTTP2, "keyB", base.Add(3*time.Second), models.LifetimePerTest)
			mA2 := makeAppStartSkipTestMock("rec-A2", models.HTTP2, "keyA", base.Add(22*time.Second), models.LifetimePerTest)
			for _, m := range []*models.Mock{mA1, mB1, mA2} {
				if err := disk.Add(m); err != nil {
					t.Fatal(err)
				}
			}
			if err := disk.Flush(); err != nil {
				t.Fatal(err)
			}
			disk.Finalize()
			pool := []string{"rec-A1", "rec-B1", "rec-A2"}
			pw, err := NewExactPoolWindow(disk, 32<<10, pool, true, windows[0].Start, zap.NewNop())
			if err != nil {
				t.Fatal(err)
			}
			mm := NewMockManager(NewTreeDb(customComparator), NewTreeDb(customComparator), zap.NewNop())
			defer mm.Close()
			mm.ResetForReplaySession()
			mm.ArmSetFence()
			mm.SetExactMatching(true)
			mm.SeedRecordedWindows(windows)
			mm.SetExactPoolWindow(pw)
			mm.SetAppStartRecordingSource(disk.RangeKeys)
			if enableSkip {
				mm.SetAppStartRecordingMetaSource(disk.RangeKeysSkippingMeta)
			}
			mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
			mm.ServeExactPool(models.PoolKeyNone, pool)

			used := map[string]bool{}
			call := func(k string) string {
				end := mm.BeginWindowCall()
				defer end()
				if err := integrations.EnsureWindowCohort(mm, models.HTTP2, k); err != nil {
					t.Fatal(err)
				}
				picked := "REFUSED"
				_, _ = integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{k}, func(_ string, load func() (*models.Mock, error)) bool {
					mk, err := load()
					if err == nil && mk != nil && !used[mk.Name] {
						picked = mk.Name
						used[mk.Name] = true
						return false
					}
					return true
				})
				return picked
			}
			// App start: A, A, B
			out := []string{call("keyA"), call("keyA"), call("keyB")}
			// Transition through Test 1 into next pause: A
			mm.ServeExactTest("test-1", nil)
			mm.ServeExactPool(models.PoolKeyNone, pool)
			out = append(out, call("keyA"))
			return out
		}
		gotOn := runAAB(true)
		gotOff := runAAB(false)
		want := []string{"rec-A1", "REFUSED", "rec-B1", "rec-A2"}
		for i := range want {
			if gotOn[i] != want[i] || gotOff[i] != want[i] {
				t.Fatalf("Q20 A,A,B mismatch: ON=%v OFF=%v want=%v", gotOn, gotOff, want)
			}
		}
	})
}

// TestAppStartPreDecodeSkip_WayBF1_And_F5 verifies cc2 strict+mem F1 and F5:
//  1. 5,000 equal startup copies + 1 hidden later-pause copy: at app start all
//     5,000 startup copies stay admitted in memory via Way B
//     (HasDeferredGiantCohort == false, 0 later-pause decodes), and once Test 1
//     opens w.appStartCompleteView is cleared (F5) and the 1 later-pause copy
//     is visible in the next pause.
//  2. 6,003 equal later-pause copies polled at app start -> Test 1 open ->
//     next pause: 0 decodes at app start, Test 1 does NOT permanently mark
//     giantKeys, and the next pause admits all 6,003 into memory via Way B.
func TestAppStartPreDecodeSkip_WayBF1_And_F5(t *testing.T) {
	const exactKey = "h2:wayb-f1-key"
	const path = "/poll-f1"
	t.Cleanup(models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{exactKey}
		}
		return nil
	}))
	t.Cleanup(integrations.RegisterExactPoolRequestKeyKind(models.HTTP2))
	t.Cleanup(integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{exactKey}, false, 0
		}
		return nil, true, 0
	}))

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
		{TestCase: "test-2", Start: base.Add(30 * time.Second), End: base.Add(40 * time.Second)},
	}

	t.Run("5000_startup_plus_1_later_stays_WayB_and_F5_clears_view", func(t *testing.T) {
		disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)
		disk.SetSortByReqTime()
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		pool := make([]string, 0, 5001)
		for i := 0; i < 5000; i++ {
			nm := fmt.Sprintf("boot-%04d", i)
			ts := base.Add(1*time.Second + time.Duration(i)*time.Microsecond)
			if err := disk.Add(makeAppStartSkipTestMock(nm, models.HTTP2, path, ts, models.LifetimePerTest)); err != nil {
				t.Fatal(err)
			}
			pool = append(pool, nm)
		}
		if err := disk.Add(makeAppStartSkipTestMock("later-one", models.HTTP2, path, base.Add(22*time.Second), models.LifetimePerTest)); err != nil {
			t.Fatal(err)
		}
		pool = append(pool, "later-one")
		if err := disk.Flush(); err != nil {
			t.Fatal(err)
		}
		disk.Finalize()

		pw, err := NewExactPoolWindow(disk, 32<<10, pool, true, windows[0].Start, zap.NewNop())
		if err != nil {
			t.Fatal(err)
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
		mm.ServeExactPool(models.PoolKeyNone, pool)

		end := mm.BeginWindowCall()
		if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
			end()
			t.Fatalf("EnsureWindowCohort at app start: %v", err)
		}
		end()
		if integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
			t.Fatalf("5000 startup + 1 later-pause must stay Way B in memory, not giantKeys")
		}
		pw.mu.Lock()
		resCount := len(pw.resident)
		pw.mu.Unlock()
		if resCount != 5000 {
			t.Fatalf("expected 5000 startup copies resident in memory, got %d", resCount)
		}

		// Open Test 1 -> F5 requires appStartCompleteView cleared immediately.
		mm.ServeExactTest("test-1", nil)
		endT1 := mm.BeginWindowCall()
		_ = integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey)
		endT1()
		pw.mu.Lock()
		viewAfterT1 := pw.appStartCompleteView
		pw.mu.Unlock()
		if viewAfterT1 != nil {
			t.Fatalf("F5: expected appStartCompleteView == nil after Test 1 starts")
		}

		// Pause after Test 1 -> all 5,001 visible, still Way B in memory.
		mm.ServeExactPool(models.PoolKeyNone, pool)
		endP := mm.BeginWindowCall()
		if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
			endP()
			t.Fatal(err)
		}
		endP()
		if integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
			t.Fatalf("pause after Test 1 must stay Way B in memory")
		}
		pw.mu.Lock()
		resAfter := len(pw.resident)
		pw.mu.Unlock()
		if resAfter != 5001 {
			t.Fatalf("expected all 5001 resident in pause, got %d", resAfter)
		}
	})

	t.Run("6003_later_pause_AppStart_Test1_Pause_retains_WayB", func(t *testing.T) {
		disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(8 << 20)
		disk.SetSortByReqTime()
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		pool := make([]string, 0, 6003)
		for i := 0; i < 6003; i++ {
			nm := fmt.Sprintf("p2-%04d", i)
			ts := base.Add(22*time.Second + time.Duration(i)*time.Microsecond)
			if err := disk.Add(makeAppStartSkipTestMock(nm, models.HTTP2, path, ts, models.LifetimePerTest)); err != nil {
				t.Fatal(err)
			}
			pool = append(pool, nm)
		}
		if err := disk.Flush(); err != nil {
			t.Fatal(err)
		}
		disk.Finalize()

		pw, err := NewExactPoolWindow(disk, 32<<10, pool, true, windows[0].Start, zap.NewNop())
		if err != nil {
			t.Fatal(err)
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
		mm.ServeExactPool(models.PoolKeyNone, pool)

		// 1. App start -> 0 decodes, not giantKeys.
		l0 := disk.DiskLoads()
		end0 := mm.BeginWindowCall()
		if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
			end0()
			t.Fatal(err)
		}
		end0()
		if disk.DiskLoads() != l0 {
			t.Fatalf("expected 0 loads at app start, got %d", disk.DiskLoads()-l0)
		}

		// 2. Open Test 1 -> partial visibility must NOT poison giantKeys.
		mm.ServeExactTest("test-1", nil)
		end1 := mm.BeginWindowCall()
		if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
			end1()
			t.Fatal(err)
		}
		end1()
		if integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
			t.Fatalf("F1: open Test 1 partial visibility must not mark giantKeys")
		}

		// 3. Next pause -> Way B admits all 6,003 into memory cleanly.
		mm.ServeExactPool(models.PoolKeyNone, pool)
		end2 := mm.BeginWindowCall()
		if err := integrations.EnsureWindowCohort(mm, models.HTTP2, exactKey); err != nil {
			end2()
			t.Fatal(err)
		}
		end2()
		if integrations.HasDeferredGiantCohort(mm, models.HTTP2, exactKey) {
			t.Fatalf("F1: next pause must admit 6003 equal cohort via Way B, not giantKeys")
		}
		pw.mu.Lock()
		resCount := len(pw.resident)
		pw.mu.Unlock()
		if resCount != 6003 {
			t.Fatalf("expected 6003 resident in next pause, got %d", resCount)
		}
	})
}

// TestAppStartPreDecodeSkip_F6_ExtraExemptionsAndSegmented closes cc2 strict F6:
// reusableWorker, ProtocolPhase, SessionCallsDeclared, and segmented index.
func TestAppStartPreDecodeSkip_F6_ExtraExemptionsAndSegmented(t *testing.T) {
	const exactKey = "h2:f6-exemptions"
	const path = "/f6-ex"
	t.Cleanup(models.RegisterRequestKeys(models.HTTP2, func(m *models.Mock) []string {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{exactKey}
		}
		return nil
	}))
	t.Cleanup(integrations.RegisterExactPoolRequestKeyKind(models.HTTP2))
	t.Cleanup(integrations.RegisterWindowKeyExtractor(models.HTTP2, func(m *models.Mock) ([]string, bool, uint8) {
		if m != nil && m.Kind == models.HTTP2 {
			return []string{exactKey}, false, 0
		}
		return nil, true, 0
	}))

	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "test-1", Start: base.Add(10 * time.Second), End: base.Add(20 * time.Second)},
	}

	disk, err := NewDiskMocksWithBudget(zap.NewNop(), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(1) // segmented compact index
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

	pool := make([]string, 0, 1202)
	for i := 0; i < 1200; i++ {
		nm := fmt.Sprintf("seg-later-%04d", i)
		ts := base.Add(21*time.Second + time.Duration(i)*time.Microsecond)
		if err := disk.Add(makeAppStartSkipTestMock(nm, models.HTTP2, path, ts, models.LifetimePerTest)); err != nil {
			t.Fatal(err)
		}
		pool = append(pool, nm)
	}
	workerMk := makeAppStartSkipTestMock("ex-worker", models.HTTP2, path, base.Add(25*time.Second), models.LifetimePerTest)
	protoMk := makeAppStartSkipTestMock("ex-protophase", models.HTTP2, path, base.Add(26*time.Second), models.LifetimePerTest)
	delete(protoMk.Spec.Metadata, models.MetadataLifetimeKey)
	protoMk.Spec.Metadata["type"] = "config"
	for _, em := range []*models.Mock{workerMk, protoMk} {
		if err := disk.Add(em); err != nil {
			t.Fatal(err)
		}
		pool = append(pool, em.Name)
	}
	if err := disk.Flush(); err != nil {
		t.Fatal(err)
	}
	disk.Finalize()
	if !disk.IsSegmentedCompactIndex() {
		t.Fatalf("expected segmented compact index")
	}

	pw, err := NewExactPoolWindow(disk, 32<<10, pool, true, windows[0].Start, zap.NewNop())
	if err != nil {
		t.Fatal(err)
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
	mm.ServeExactWorkerReusableRules([]string{"ex-worker"}, nil, []string{"ex-worker"})
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, base.Add(time.Hour))
	mm.ServeExactPool(models.PoolKeyNone, pool)

	l0 := disk.DiskLoads()
	seen := map[string]bool{}
	if _, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{exactKey}, func(_ string, load func() (*models.Mock, error)) bool {
		if mk, lerr := load(); lerr == nil && mk != nil {
			seen[mk.Name] = true
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if !seen["ex-worker"] || !seen["ex-protophase"] || len(seen) != 2 {
		t.Fatalf("segmented F6 exemptions: got %v, want {ex-worker, ex-protophase}", seen)
	}
	if delta := disk.DiskLoads() - l0; delta > 4 {
		t.Fatalf("expected <= 4 decodes across 1202 segmented mocks, got %d", delta)
	}

	// SessionCallsDeclared disables pre-decode skip cleanly.
	models.SetSessionCalls([]models.SessionCallRule{{Host: "svc.local", Path: path}})
	t.Cleanup(func() { models.SetSessionCalls(nil) })
	l1 := disk.DiskLoads()
	countDeclared := 0
	if _, err := integrations.RangeRecordedSetByKeys(mm, models.HTTP2, []string{exactKey}, func(_ string, load func() (*models.Mock, error)) bool {
		if mk, lerr := load(); lerr == nil && mk != nil {
			countDeclared++
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if disk.DiskLoads()-l1 < 1200 {
		t.Fatalf("SessionCallsDeclared=true must disable pre-decode skip and decode all 1200+ mocks, got loads=%d", disk.DiskLoads()-l1)
	}
	if countDeclared != 1202 {
		t.Fatalf("SessionCallsDeclared=true must see all 1202 mocks, got %d", countDeclared)
	}
}
