package generic_test

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/generic"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/provenswitch"
	"go.uber.org/zap"
)

func testUUIDForID(id int) string {
	h := []byte(fmt.Sprintf("%x", md5.Sum([]byte(fmt.Sprintf("%d", id)))))
	h[12], h[16] = '4', 'a'
	return fmt.Sprintf("%s-%s-%s-%s-%s", h[:8], h[8:12], h[12:16], h[16:20], h[20:])
}

func mkGenericB64Mock(name, req, resp string, at time.Time, filtered bool, lt models.Lifetime) *models.Mock {
	return &models.Mock{
		Version: models.GetVersion(),
		Name:    name,
		Kind:    models.GENERIC,
		Spec: models.MockSpec{
			ReqTimestampMock: at,
			ResTimestampMock: at.Add(time.Millisecond),
			GenericRequests: []models.Payload{{
				Origin: models.FromClient,
				Message: []models.OutputBinary{{
					Type: "binary",
					Data: base64.StdEncoding.EncodeToString([]byte(req)),
				}},
			}},
			GenericResponses: []models.Payload{{
				Origin: models.FromServer,
				Message: []models.OutputBinary{{
					Type: "binary",
					Data: base64.StdEncoding.EncodeToString([]byte(resp)),
				}},
			}},
		},
		TestModeInfo: models.TestModeInfo{
			IsFiltered: filtered,
			Lifetime:   lt,
		},
	}
}

func TestGeneric_UUIDEchoWriteAndOpenReadRefusal(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	baseTS := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	liveNow := baseTS.Add(24 * time.Hour)

	modes := []struct {
		name   string
		proven string
		disk   bool
	}{
		{"m0_ram", "", false},
		{"m0_disk", "", true},
		{"m1_ram", "1", false},
		{"m1_disk", "1", true},
	}

	buildStore := func(t *testing.T, proven string, disk bool, ownMocks, outsideMocks []*models.Mock, openTest bool) *proxy.MockManager {
		t.Helper()
		t.Setenv(provenswitch.Env, proven)
		mm := proxy.NewMockManager(nil, nil, logger)
		t.Cleanup(mm.Close)
		mm.ResetForReplaySession()
		mm.ArmSetFence()
		mm.SeedStartupCutoff(baseTS)
		mm.SetExactMatching(true)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		seedGenericPauseSchedule(mm, baseTS, []time.Duration{10 * time.Second, 30 * time.Second}, 10*time.Second)

		if disk {
			dm, err := proxy.NewDiskMocksWithBudget(logger, 0)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = dm.Close() })
			for _, m := range ownMocks {
				if err := dm.Add(m); err != nil {
					t.Fatalf("disk.Add(%s): %v", m.Name, err)
				}
			}
			for _, m := range outsideMocks {
				if err := dm.Add(m); err != nil {
					t.Fatalf("disk.Add(%s): %v", m.Name, err)
				}
			}
			dm.Finalize()
			mm.SetRecordedOfKind(dm.RangeKind)
			mm.SetRecordingSource(dm.RangeKeys)
		}

		mm.SetMocksWithWindow(ownMocks, outsideMocks, models.BaseTime, baseTS.Add(time.Hour))
		outNames := make([]string, 0, len(outsideMocks))
		for _, m := range outsideMocks {
			outNames = append(outNames, m.Name)
		}
		if proven == "1" {
			mm.ServeExactWorker(outNames)
			mm.ServeExactTest("test-1", nil)
			if openTest {
				mm.ServeExactTest("test-2", ownMocks)
			} else {
				mm.ServeExactPool(models.PoolKeyNone, outNames)
			}
		} else {
			mm.SetFilteredMocksWithWindow(nil, baseTS.Add(10*time.Second), baseTS.Add(20*time.Second))
			mm.CloseActiveTestWindow()
			if openTest {
				mm.SetFilteredMocksWithWindow(ownMocks, baseTS.Add(30*time.Second), baseTS.Add(40*time.Second))
			}
		}
		return mm
	}

	for _, md := range modes {
		md := md
		t.Run(md.name, func(t *testing.T) {
			t.Run("gap_200c_never_recorded_uuid_write_echo_refused", func(t *testing.T) {
				var writes []*models.Mock
				for i := 0; i < 64; i++ {
					u := testUUIDForID(1600000 + i)
					writes = append(writes, mkGenericB64Mock(
						fmt.Sprintf("w-%03d", i),
						fmt.Sprintf("WRITE log %s\n", u),
						fmt.Sprintf("wrote-%s\n", u),
						baseTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
						false,
						models.LifetimeSession,
					))
				}
				mm := buildStore(t, md.proven, md.disk, nil, writes, false)

				const callers = 200
				var answered atomic.Int32
				var wg sync.WaitGroup
				wg.Add(callers)
				for i := 0; i < callers; i++ {
					i := i
					go func() {
						defer wg.Done()
						liveU := testUUIDForID(8900100 + i)
						ok, _, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE log %s\n", liveU))}, mm)
						if err == nil && ok {
							answered.Add(1)
						}
					}()
				}
				wg.Wait()
				if got := answered.Load(); got != 0 {
					t.Fatalf("gap 200c never-recorded UUID writes echoing rec UUID: answered=%d/200, want 0", got)
				}
			})

			t.Run("gap_single_recorded_uuid_write_echo_refused", func(t *testing.T) {
				u := testUUIDForID(1600001)
				single := []*models.Mock{
					mkGenericB64Mock(
						"w-single",
						fmt.Sprintf("WRITE log %s\n", u),
						fmt.Sprintf("wrote-%s\n", u),
						baseTS.Add(22*time.Second),
						false,
						models.LifetimeSession,
					),
				}
				mm := buildStore(t, md.proven, md.disk, nil, single, false)
				liveU := testUUIDForID(8900999)
				ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE log %s\n", liveU))}, mm)
				if err == nil && ok {
					t.Fatalf("single recorded echoing UUID write MUST refuse, got %q", decodeGenericRespData(t, resp))
				}
			})

			t.Run("open_200c_never_recorded_uuid_read_echo_refused", func(t *testing.T) {
				var ownReads []*models.Mock
				ownIDs := []int{1000002, 1700020, 1700021, 1700022, 1700023}
				for i, id := range ownIDs {
					u := testUUIDForID(id)
					ownReads = append(ownReads, mkGenericB64Mock(
						fmt.Sprintf("own-r-%d", i),
						fmt.Sprintf("READ own %s\n", u),
						fmt.Sprintf("own-%s\n", u),
						baseTS.Add(31*time.Second+time.Duration(i)*time.Millisecond),
						true,
						models.LifetimePerTest,
					))
				}
				var outReads []*models.Mock
				for i := 0; i < 32; i++ {
					u := testUUIDForID(1500000 + i)
					outReads = append(outReads, mkGenericB64Mock(
						fmt.Sprintf("out-r-%03d", i),
						fmt.Sprintf("READ own %s\n", u),
						fmt.Sprintf("own-%s\n", u),
						baseTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
						false,
						models.LifetimeSession,
					))
				}
				mm := buildStore(t, md.proven, md.disk, ownReads, outReads, true)

				const callers = 200
				var answered atomic.Int32
				var wg sync.WaitGroup
				wg.Add(callers)
				for i := 0; i < callers; i++ {
					i := i
					go func() {
						defer wg.Done()
						liveU := testUUIDForID(8900100 + i)
						ok, _, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("READ own %s\n", liveU))}, mm)
						if err == nil && ok {
							answered.Add(1)
						}
					}()
				}
				wg.Wait()
				if got := answered.Load(); got != 0 {
					t.Fatalf("open-test 200c never-recorded UUID reads: answered=%d/200, want 0", got)
				}
			})

			t.Run("controls_equal_read_bare_receipt_and_mixed_date_uuid", func(t *testing.T) {
				uEq := testUUIDForID(1500001)
				uBare := testUUIDForID(1600010)
				uMixDate := testUUIDForID(1600020)
				uMixEcho := testUUIDForID(1600030)
				outside := []*models.Mock{
					mkGenericB64Mock("eq-r", fmt.Sprintf("READ own %s\n", uEq), fmt.Sprintf("own-%s\n", uEq), baseTS.Add(22*time.Second), false, models.LifetimeSession),
					mkGenericB64Mock("bare-w", fmt.Sprintf("WRITE bare %s\n", uBare), "OK\n", baseTS.Add(22*time.Second+time.Millisecond), false, models.LifetimeSession),
					mkGenericB64Mock("mix-date-only", fmt.Sprintf("WRITE mixd %s 2026-12-27\n", uMixDate), "ack-2026-12-27\n", baseTS.Add(22*time.Second+2*time.Millisecond), false, models.LifetimeSession),
					mkGenericB64Mock("mix-uuid-echo", fmt.Sprintf("WRITE mixe %s 2026-12-27\n", uMixEcho), fmt.Sprintf("wrote-%s-2026-12-27\n", uMixEcho), baseTS.Add(22*time.Second+3*time.Millisecond), false, models.LifetimeSession),
				}
				mm := buildStore(t, md.proven, md.disk, nil, outside, false)

				// 1. Equal read MUST stay served.
				ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("READ own %s\n", uEq))}, mm)
				if err != nil || !ok || strings.TrimSpace(decodeGenericRespData(t, resp)) != "own-"+uEq {
					t.Fatalf("equal UUID read must serve: ok=%v got=%q err=%v", ok, decodeGenericRespData(t, resp), err)
				}

				// 2. Non-echoing bare-receipt write MUST stay served.
				ok, resp, err = generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE bare %s\n", testUUIDForID(8900501)))}, mm)
				if err != nil || !ok || strings.TrimSpace(decodeGenericRespData(t, resp)) != "OK" {
					t.Fatalf("bare-receipt UUID write must serve: ok=%v got=%q err=%v", ok, decodeGenericRespData(t, resp), err)
				}

				// 3. Mixed date+UUID write echoing ONLY the clock-shifted date MUST stay served.
				ok, resp, err = generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE mixd %s 2026-12-28\n", testUUIDForID(8900502)))}, mm)
				if err != nil || !ok || strings.TrimSpace(decodeGenericRespData(t, resp)) != "ack-2026-12-27" {
					t.Fatalf("mixed date+UUID write echoing only clock-shifted date must serve: ok=%v got=%q err=%v", ok, decodeGenericRespData(t, resp), err)
				}

				// 4. Mixed date+UUID write echoing the differing UUID MUST be refused.
				ok, resp, err = generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE mixe %s 2026-12-28\n", testUUIDForID(8900503)))}, mm)
				if err == nil && ok {
					t.Fatalf("mixed date+UUID write echoing differing UUID MUST refuse, got %q", decodeGenericRespData(t, resp))
				}
			})

			t.Run("gap_200c_uuid_and_date_write_echo_refused", func(t *testing.T) {
				var writes []*models.Mock
				for i := 0; i < 64; i++ {
					u := testUUIDForID(1610000 + i)
					writes = append(writes, mkGenericB64Mock(
						fmt.Sprintf("wd-%03d", i),
						fmt.Sprintf("WRITE log %s 2026-12-27\n", u),
						fmt.Sprintf("wrote-%s\n", u),
						baseTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
						false,
						models.LifetimeSession,
					))
				}
				mm := buildStore(t, md.proven, md.disk, nil, writes, false)

				const callers = 200
				var answered atomic.Int32
				var wg sync.WaitGroup
				wg.Add(callers)
				for i := 0; i < callers; i++ {
					i := i
					go func() {
						defer wg.Done()
						liveU := testUUIDForID(8910100 + i)
						ok, _, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE log %s 2026-12-28\n", liveU))}, mm)
						if err == nil && ok {
							answered.Add(1)
						}
					}()
				}
				wg.Wait()
				if got := answered.Load(); got != 0 {
					t.Fatalf("gap 200c UUID+date writes echoing rec UUID: answered=%d/200, want 0", got)
				}
			})

			t.Run("open_200c_uuid_and_date_read_echo_refused", func(t *testing.T) {
				var ownReads []*models.Mock
				ownIDs := []int{1000002, 1700020, 1700021, 1700022, 1700023}
				for i, id := range ownIDs {
					u := testUUIDForID(id)
					ownReads = append(ownReads, mkGenericB64Mock(
						fmt.Sprintf("own-rd-%d", i),
						fmt.Sprintf("READ own %s 2026-12-27\n", u),
						fmt.Sprintf("own-%s\n", u),
						baseTS.Add(31*time.Second+time.Duration(i)*time.Millisecond),
						true,
						models.LifetimePerTest,
					))
				}
				var outReads []*models.Mock
				for i := 0; i < 32; i++ {
					u := testUUIDForID(1510000 + i)
					outReads = append(outReads, mkGenericB64Mock(
						fmt.Sprintf("out-rd-%03d", i),
						fmt.Sprintf("READ own %s 2026-12-27\n", u),
						fmt.Sprintf("own-%s\n", u),
						baseTS.Add(22*time.Second+time.Duration(i)*time.Millisecond),
						false,
						models.LifetimeSession,
					))
				}
				mm := buildStore(t, md.proven, md.disk, ownReads, outReads, true)

				const callers = 200
				var answered atomic.Int32
				var wg sync.WaitGroup
				wg.Add(callers)
				for i := 0; i < callers; i++ {
					i := i
					go func() {
						defer wg.Done()
						liveU := testUUIDForID(8910100 + i)
						ok, _, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("READ own %s 2026-12-28\n", liveU))}, mm)
						if err == nil && ok {
							answered.Add(1)
						}
					}()
				}
				wg.Wait()
				if got := answered.Load(); got != 0 {
					t.Fatalf("open-test 200c UUID+date reads: answered=%d/200, want 0", got)
				}
			})

			t.Run("new_uuid_and_never_recorded_old_date_refused_gap_and_open", func(t *testing.T) {
				for _, openTest := range []bool{false, true} {
					state := "gap"
					if openTest {
						state = "open"
					}
					t.Run(state, func(t *testing.T) {
						uBare := testUUIDForID(1620010)
						uEcho := testUUIDForID(1620020)
						outside := []*models.Mock{
							mkGenericB64Mock("olddate-bare", fmt.Sprintf("WRITE bare %s 2026-12-27\n", uBare), "OK\n", baseTS.Add(22*time.Second), false, models.LifetimeSession),
							mkGenericB64Mock("olddate-echo", fmt.Sprintf("WRITE log %s 2026-12-27\n", uEcho), fmt.Sprintf("wrote-%s\n", uEcho), baseTS.Add(22*time.Second+time.Millisecond), false, models.LifetimeSession),
						}
						mm := buildStore(t, md.proven, md.disk, nil, outside, openTest)

						if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE bare %s 2019-03-04\n", testUUIDForID(8920010)))}, mm); err == nil && ok {
							t.Fatalf("%s bare write with new UUID + never-recorded old date 2019-03-04 MUST refuse, got %q", state, decodeGenericRespData(t, resp))
						}
						if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE log %s 2019-03-04\n", testUUIDForID(8920020)))}, mm); err == nil && ok {
							t.Fatalf("%s echoing write with new UUID + never-recorded old date 2019-03-04 MUST refuse, got %q", state, decodeGenericRespData(t, resp))
						}
					})
				}
			})

			t.Run("recorded_uuid_later_date_never_returns_other_uuid", func(t *testing.T) {
				uA := testUUIDForID(1630001)
				uB := testUUIDForID(1630002)
				for _, swap := range []bool{false, true} {
					mA := mkGenericB64Mock("rec-uA-old", fmt.Sprintf("READ own %s 2026-12-27\n", uA), fmt.Sprintf("own-%s\n", uA), baseTS.Add(22*time.Second), false, models.LifetimeSession)
					mB := mkGenericB64Mock("rec-uB-new", fmt.Sprintf("READ own %s 2026-12-28\n", uB), fmt.Sprintf("own-%s\n", uB), baseTS.Add(22*time.Second+time.Millisecond), false, models.LifetimeSession)
					outside := []*models.Mock{mA, mB}
					if swap {
						outside = []*models.Mock{mB, mA}
					}
					mm := buildStore(t, md.proven, md.disk, nil, outside, false)
					ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("READ own %s 2026-12-28\n", uA))}, mm)
					if err != nil {
						t.Fatalf("swap=%v err=%v", swap, err)
					}
					if ok {
						got := strings.TrimSpace(decodeGenericRespData(t, resp))
						if got != "own-"+uA {
							t.Fatalf("swap=%v recorded UUID %s with later date got wrong UUID row %q", swap, uA, got)
						}
					}
				}
			})

			t.Run("disk_appstart_stream_echoing_uuid_refused", func(t *testing.T) {
				if !md.disk {
					t.Skip("disk-only subtest")
				}
				t.Setenv(provenswitch.Env, md.proven)
				u := testUUIDForID(1600077)
				diskRec := mkGenericB64Mock("disk-w-echo", fmt.Sprintf("WRITE log %s\n", u), fmt.Sprintf("wrote-%s\n", u), baseTS, false, models.LifetimeSession)
				dm, err := proxy.NewDiskMocksWithBudget(logger, 0)
				if err != nil {
					t.Fatalf("NewDiskMocksWithBudget: %v", err)
				}
				t.Cleanup(func() { _ = dm.Close() })
				if err := dm.Add(diskRec); err != nil {
					t.Fatalf("disk.Add: %v", err)
				}
				dm.Finalize()

				mm := proxy.NewMockManager(nil, nil, logger)
				t.Cleanup(mm.Close)
				mm.ResetForReplaySession()
				mm.ArmSetFence()
				mm.SeedStartupCutoff(baseTS)
				mm.SetExactMatching(true)
				mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
				mm.SetRecordedOfKind(dm.RangeKind)
				mm.SetRecordingSource(dm.RangeKeys)
				mm.SetMocksWithWindow(nil, nil, models.BaseTime, baseTS.Add(time.Hour))
				mm.ServeExactPool(models.PoolKeyNone, nil)

				liveU := testUUIDForID(8900777)
				ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{[]byte(fmt.Sprintf("WRITE log %s\n", liveU))}, mm)
				if err == nil && ok {
					t.Fatalf("app-start disk stream echoing UUID write MUST refuse, got %q", decodeGenericRespData(t, resp))
				}
			})
		})
	}
}
