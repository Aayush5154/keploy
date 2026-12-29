package replayer_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQL_JobStart_LaterRecordedIDConfirmed reproduces kit-jobstart round 3:
// 10 recorded jobs (start + pauses 1..8 + inside test 8), each writing
// ("started", "finished") with its own UUID, where pause 5 holds bootID.
// When replay sends bootID at app start (before Test 1) and in earlier pauses
// (p1, p3) as well as p5/p7/p9/open8, app start (and pauses matching 3.13.23)
// must confirm instead of refusing because bootID sits in later pause 5.
func TestMySQL_JobStart_LaterRecordedIDConfirmed(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	liveNow := t0.Add(time.Hour)
	const sqlText = "INSERT INTO jobs (job_id, event) VALUES (?, ?)"

	windows := make([]models.TestWindow, 10)
	for i := 0; i < 10; i++ {
		st := t0.Add(time.Duration(20+i*20) * time.Second)
		windows[i] = models.TestWindow{
			TestCase: fmt.Sprintf("T%d", i+1),
			Start:    st,
			End:      st.Add(5 * time.Second),
		}
	}

	bootID := "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	var allMocks []*models.Mock
	var outsideNames []string
	var startNames []string
	var ord int64 = 1
	addJob := func(prefix, jid string, at time.Time, perTest, isStart bool) {
		for s, ev := range []string{"started", "finished"} {
			m := mkBareOKExecWriteMock(fmt.Sprintf("%s-%s", prefix, ev), sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: jid},
				{Type: uint16(mysql.FieldTypeVarString), Value: ev},
			}, at.Add(time.Duration(s)*10*time.Millisecond), ord)
			ord++
			m.Spec.Metadata["database"] = "shop"
			m.Spec.Metadata["connID"] = "c1"
			m.TestModeInfo.Lifetime = models.LifetimePerTest
			if perTest {
				m.TestModeInfo.IsFiltered = true
			} else {
				outsideNames = append(outsideNames, m.Name)
				if isStart {
					startNames = append(startNames, m.Name)
				}
			}
			allMocks = append(allMocks, m)
		}
	}

	// Job 0 at app start (before T1).
	addJob("start", r11UUID(9510000), t0.Add(5*time.Second), false, true)
	// Jobs 1..8 in pauses 1..8 (pause 5 holds bootID).
	for p := 1; p <= 8; p++ {
		jid := r11UUID(9510000 + p)
		if p == 5 {
			jid = bootID
		}
		addJob(fmt.Sprintf("p%d", p), jid, windows[p-1].End.Add(5*time.Second), false, false)
	}
	// Job 9 inside T8.
	addJob("t8", r11UUID(9510099), windows[7].Start.Add(2*time.Second), true, false)

	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 4<<20)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(16 << 20)
	disk.SetSortByReqTime()
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range allMocks {
		if err := disk.Add(m); err != nil {
			t.Fatalf("disk.Add %s: %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 256<<10, startNames, false, t0, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	mm := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(func() { mm.Close() })
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SeedRecordedWindows(windows)
	mm.SetExactPoolWindow(pw)
	mm.SetRecordedAll(disk.RangeAll)
	mm.SetRecordingSource(disk.RangeKeys)
	mm.SetAppStartRecordingSource(disk.RangeKeys)
	mm.SetRecordedOfKind(disk.RangeKind)
	mm.SetMocksWithWindow(nil, nil, models.BaseTime, t0.Add(time.Hour))
	ks := dynamicval.NewKnownSet()
	ks.Freeze()
	mm.SetInboundOrigin(ks, false)

	// Stage app start (before T1): only startNames visible in the pool,
	// while bootID sits in later pause 5.
	mm.ServeExactPool("start", startNames)
	_ = outsideNames

	for _, ev := range []string{"started", "finished"} {
		req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: bootID},
			{Type: uint16(mysql.FieldTypeVarString), Value: ev},
		})
		dc.Database = "shop"
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
		if err != nil || !ok || resp == nil {
			t.Fatalf("app start write with later-recorded bootID (%s) must confirm, got ok=%v resp=%v err=%v miss=%s", ev, ok, resp, err, miss)
		}
	}

	// Full live shape from kit-jobstart round 3: all 18 outside mocks visible in
	// the exact pool, 2 of the 20 recordings (p7) carry a learned mark on
	// body.parameters.0.value, NO time column so pause 5's (bootID, started/finished)
	// is byte-equal to the live call; test both plain and strict noise engine
	// across start, p1, p3, and p5.
	for _, strictEng := range []bool{false, true} {
		label := "full_pool_plain"
		if strictEng {
			label = "full_pool_strict"
		}
		t.Run(label, func(t *testing.T) {
			var fMocks []*models.Mock
			var fOutside []string
			var fOrd int64 = 1
			addFullJob := func(prefix, jid string, at time.Time, perTest, marked bool) {
				for s, ev := range []string{"started", "finished"} {
					m := mkBareOKExecWriteMock(fmt.Sprintf("%s-%s", prefix, ev), sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: jid},
						{Type: uint16(mysql.FieldTypeVarString), Value: ev},
					}, at.Add(time.Duration(s)*10*time.Millisecond), fOrd)
					fOrd++
					m.Spec.Metadata["database"] = "shop"
					m.Spec.Metadata["connID"] = "c1"
					m.TestModeInfo.Lifetime = models.LifetimePerTest
					if marked {
						m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
					}
					if perTest {
						m.TestModeInfo.IsFiltered = true
					} else {
						fOutside = append(fOutside, m.Name)
					}
					fMocks = append(fMocks, m)
				}
			}
			addFullJob("start", r11UUID(9520000), t0.Add(5*time.Second), false, false)
			for p := 1; p <= 8; p++ {
				jid := r11UUID(9520000 + p)
				if p == 5 {
					jid = bootID
				}
				addFullJob(fmt.Sprintf("p%d", p), jid, windows[p-1].End.Add(5*time.Second), false, p == 7)
			}
			addFullJob("t8", r11UUID(9520099), windows[7].Start.Add(2*time.Second), true, false)

			fDisk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 4<<20)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = fDisk.Close() })
			fDisk.SetIndexBudget(16 << 20)
			fDisk.SetSortByReqTime()
			fDisk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
			for _, m := range fMocks {
				if err := fDisk.Add(m); err != nil {
					t.Fatalf("disk.Add %s: %v", m.Name, err)
				}
			}
			if err := fDisk.Flush(); err != nil {
				t.Fatalf("disk.Flush: %v", err)
			}
			fDisk.Finalize()

			fPW, err := proxy.NewExactPoolWindow(fDisk, 256<<10, fOutside, false, t0, zap.NewNop())
			if err != nil {
				t.Fatalf("NewExactPoolWindow: %v", err)
			}
			fMM := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(func() { fMM.Close() })
			fMM.SetExactMatching(true)
			fMM.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
			fMM.SeedRecordedWindows(windows)
			fMM.SetExactPoolWindow(fPW)
			fMM.SetRecordedAll(fDisk.RangeAll)
			fMM.SetRecordingSource(fDisk.RangeKeys)
			fMM.SetAppStartRecordingSource(fDisk.RangeKeys)
			fMM.SetRecordedOfKind(fDisk.RangeKind)
			fMM.StageExactBackground("")
			fMM.SetMocksWithWindow(nil, fMocks, models.BaseTime, t0.Add(time.Hour))
			fMM.ServeExactPool("startup", fOutside)
			ks := dynamicval.NewKnownSet()
			ks.Freeze()
			fMM.SetInboundOrigin(ks, false)

			match := func(req mysql.Request, dc *wire.DecodeContext) (*mysql.Response, bool, string, error) {
				if strictEng {
					return replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, fMM, dc, replayer.StrictEngineForTest())
				}
				return replayer.MatchForTest(ctx, zap.NewNop(), req, fMM, dc)
			}

			checkPhase := func(phase string) {
				for _, ev := range []string{"started", "finished"} {
					req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: bootID},
						{Type: uint16(mysql.FieldTypeVarString), Value: ev},
					})
					dc.Database = "shop"
					resp, ok, miss, err := match(req, dc)
					if err != nil || !ok || resp == nil {
						t.Errorf("%s (%s): want confirmed, got ok=%v resp=%v err=%v miss=%s", phase, ev, ok, resp, err, miss)
					}
				}
			}

			checkPhase("start")
			if fMM.MockSpent("p5-started") || fMM.MockSpent("p5-finished") {
				t.Fatalf("start must NOT consume pause-5 recordings (spent: started=%v finished=%v)", fMM.MockSpent("p5-started"), fMM.MockSpent("p5-finished"))
			}
			// Advance to pause 1 (after T1).
			fMM.ServeExactTest("T1", nil)
			fMM.ReleaseExactTest("T1", windows[0].End)
			fMM.ServeExactPool("p1", fOutside)
			checkPhase("p1")
			if fMM.MockSpent("p5-started") || fMM.MockSpent("p5-finished") {
				t.Fatalf("p1 must NOT consume pause-5 recordings (spent: started=%v finished=%v)", fMM.MockSpent("p5-started"), fMM.MockSpent("p5-finished"))
			}
			// Advance to pause 3 (after T3).
			fMM.ServeExactTest("T2", nil)
			fMM.ReleaseExactTest("T2", windows[1].End)
			fMM.ServeExactTest("T3", nil)
			fMM.ReleaseExactTest("T3", windows[2].End)
			fMM.ServeExactPool("p3", fOutside)
			checkPhase("p3")
			if fMM.MockSpent("p5-started") || fMM.MockSpent("p5-finished") {
				t.Fatalf("p3 must NOT consume pause-5 recordings (spent: started=%v finished=%v)", fMM.MockSpent("p5-started"), fMM.MockSpent("p5-finished"))
			}
			// Advance to pause 5 (after T5): pause 5 still receives its own recordings.
			fMM.ServeExactTest("T4", nil)
			fMM.ReleaseExactTest("T4", windows[3].End)
			fMM.ServeExactTest("T5", nil)
			fMM.ReleaseExactTest("T5", windows[4].End)
			fMM.ServeExactPool("p5", fOutside)
			checkPhase("p5")
		})
	}
}
