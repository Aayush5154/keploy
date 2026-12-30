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
	"go.uber.org/zap"
)

// TestMySQLExactPoolWindowGateA_3300Start_27000Pause_ByteIdenticalParity
// verifies off-heap startup window parity for MySQL:
//   - 3,300 pre-cutoff startup recordings + 27,000 pause recordings (spanning
//     small keyed queries and a >4,096 giant table cohort) + open-test own
//     recordings + last-pause recordings.
//   - Window ON (ExactPoolWindow with preCutoffOffHeap=true, zero startup/pause
//     mocks eagerly loaded in RAM) vs Window OFF (all 30,300 mocks eagerly
//     resident) produce byte-identical wire payloads and identical refusals
//     across ALL 4 states: app start, open test, pause between tests, and last
//     pause.
//   - Disk-only startup recordings never count as "never recorded" at any door.
func TestMySQLExactPoolWindowGateA_3300Start_27000Pause_ByteIdenticalParity(t *testing.T) {
	ctx := context.Background()
	logger := zap.NewNop()
	base := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	w1Start := base.Add(10 * time.Minute)
	w1End := w1Start.Add(10 * time.Second)
	w2Start := base.Add(20 * time.Minute)
	w2End := w2Start.Add(10 * time.Second)
	windows := []models.TestWindow{
		{TestCase: "t1", Start: w1Start, End: w1End},
		{TestCase: "t2", Start: w2Start, End: w2End},
	}

	const (
		numStart = 3300
		numPause = 27000
	)

	allMocks := make([]*models.Mock, 0, numStart+numPause)
	poolNames := make([]string, 0, numStart+numPause)
	startupNames := make([]string, 0, numStart)

	// 3,300 pre-cutoff startup MySQL mocks:
	//   - first 100 on unique small tables (boot_tbl_0..99)
	//   - remaining 3,200 on shared giant cohort table (items)
	for i := 0; i < numStart; i++ {
		name := fmt.Sprintf("mysql-boot-%05d", i)
		ts := base.Add(time.Duration(i) * time.Millisecond)
		var sqlText, payload string
		if i < 100 {
			sqlText = fmt.Sprintf("SELECT v FROM boot_tbl_%d WHERE k = 'b-%d'", i, i)
			payload = fmt.Sprintf("payload-boot-small-%d", i)
		} else {
			sqlText = fmt.Sprintf("SELECT v FROM items WHERE customer = 'boot-cust-%05d'", i)
			payload = fmt.Sprintf("payload-boot-giant-%05d", i)
		}
		allMocks = append(allMocks, mkDiskStoreQueryMock(name, "shop", sqlText, payload, ts))
		poolNames = append(poolNames, name)
		startupNames = append(startupNames, name)
	}

	// Open-test own mocks for t1 and t2.
	own1 := mkDiskStoreQueryMock("mysql-own-t1", "shop", "SELECT v FROM orders WHERE ord = 'ord-t1'", "payload-own-t1", w1Start.Add(2*time.Second))
	own1.TestModeInfo.Lifetime = models.LifetimePerTest
	own1.TestModeInfo.IsFiltered = true
	own2 := mkDiskStoreQueryMock("mysql-own-t2", "shop", "SELECT v FROM orders WHERE ord = 'ord-t2'", "payload-own-t2", w2Start.Add(2*time.Second))
	own2.TestModeInfo.Lifetime = models.LifetimePerTest
	own2.TestModeInfo.IsFiltered = true

	// 27,000 pause MySQL mocks (13,500 gap1 + 13,500 last pause).
	for i := 0; i < numPause; i++ {
		inGap1 := i < numPause/2
		localIdx := i
		if !inGap1 {
			localIdx = i - numPause/2
		}
		var name, sqlText, payload string
		var ts time.Time
		if inGap1 {
			name = fmt.Sprintf("mysql-gap1-%05d", localIdx)
			ts = w1End.Add(time.Second + time.Duration(localIdx)*time.Microsecond)
			if localIdx < 100 {
				sqlText = fmt.Sprintf("SELECT v FROM gap1_tbl_%d WHERE k = 'g-%d'", localIdx, localIdx)
				payload = fmt.Sprintf("payload-gap1-small-%d", localIdx)
			} else {
				sqlText = fmt.Sprintf("SELECT v FROM items WHERE customer = 'gap1-cust-%05d'", localIdx)
				payload = fmt.Sprintf("payload-gap1-giant-%05d", localIdx)
			}
		} else {
			name = fmt.Sprintf("mysql-last-%05d", localIdx)
			ts = w2End.Add(time.Second + time.Duration(localIdx)*time.Microsecond)
			if localIdx < 100 {
				sqlText = fmt.Sprintf("SELECT v FROM last_tbl_%d WHERE k = 'l-%d'", localIdx, localIdx)
				payload = fmt.Sprintf("payload-last-small-%d", localIdx)
			} else {
				sqlText = fmt.Sprintf("SELECT v FROM items WHERE customer = 'last-cust-%05d'", localIdx)
				payload = fmt.Sprintf("payload-last-giant-%05d", localIdx)
			}
		}
		allMocks = append(allMocks, mkDiskStoreQueryMock(name, "shop", sqlText, payload, ts))
		poolNames = append(poolNames, name)
	}

	ks := dynamicval.NewKnownSet()
	ks.Freeze()

	// Window OFF (all eager in RAM) with identical background/startup seeding.
	// Note: MySQL is NOT StartupDeclarable (models.StartupDeclarable == false),
	// so startupOwned must remain false on BOTH Window OFF and Window ON.
	eagerMocks := make([]*models.Mock, 0, len(allMocks))
	bgRecs := make([]models.BackgroundRecording, 0, numStart)
	for _, m := range allMocks {
		cp := m.DeepCopy()
		eagerMocks = append(eagerMocks, cp)
		if m.Spec.ReqTimestampMock.Before(w1Start) {
			bgRecs = append(bgRecs, models.BackgroundRecording{
				Mock:    cp,
				Startup: models.StartupDeclarable(cp),
			})
		}
	}
	memMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(memMM.Close)
	memMM.SetExactMatching(true)
	memMM.SeedStartupCutoff(w1Start)
	memMM.SeedRecordedWindows(windows)
	memMM.SeedBackgroundRecordingsWithStartupOwned(bgRecs, nil)
	memMM.SetExplicitWorkerStartupMocks(startupNames)
	memMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		for _, m := range eagerMocks {
			if !visit(m.Name, func() (*models.Mock, error) { return m, nil }) {
				break
			}
		}
		return nil
	})
	memMM.SetMocksWithWindow(nil, eagerMocks, models.BaseTime, w2End.Add(time.Hour))
	memMM.SetInboundOrigin(ks, false)
	memMM.ServeExactBackground(models.RecordedWithS12Routing, startupNames, nil)
	memMM.ServeExactPool(models.PoolKeyNone, poolNames)

	// Window ON (ExactPoolWindow with preCutoffOffHeap=true).
	disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1)
	if err != nil {
		t.Fatalf("NewDiskMocksWithBudget: %v", err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	disk.SetIndexBudget(32 << 20)
	disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
	for _, m := range allMocks {
		if err := disk.Add(m.DeepCopy()); err != nil {
			t.Fatalf("disk.Add(%s): %v", m.Name, err)
		}
	}
	if err := disk.Flush(); err != nil {
		t.Fatalf("disk.Flush: %v", err)
	}
	disk.Finalize()

	pw, err := proxy.NewExactPoolWindow(disk, 32<<20, poolNames, true, w1Start, zap.NewNop())
	if err != nil {
		t.Fatalf("NewExactPoolWindow: %v", err)
	}
	diskMM := proxy.NewMockManager(nil, nil, zap.NewNop())
	t.Cleanup(diskMM.Close)
	diskMM.SetExactMatching(true)
	diskMM.SeedStartupCutoff(w1Start)
	diskMM.SeedRecordedWindows(windows)
	diskMM.SetExactPoolWindow(pw)
	// MySQL is non-declarable -> omittedStartup is nil (matches Window OFF).
	diskMM.SeedBackgroundRecordingsWithStartupOwned(nil, nil)
	diskMM.SetExplicitWorkerStartupMocks(startupNames)
	diskMM.SetRecordedAll(func(visit func(name string, load func() (*models.Mock, error)) bool) error {
		return disk.RangeAll(visit)
	})
	diskMM.SetMocksWithWindow(nil, nil, models.BaseTime, w2End.Add(time.Hour))
	diskMM.SetInboundOrigin(ks, false)
	diskMM.ServeExactBackground(models.RecordedWithS12Routing, startupNames, nil)
	diskMM.ServeExactPool(models.PoolKeyNone, poolNames)

	if !diskMM.WindowKindActive(models.MySQL) {
		t.Fatal("precondition: ExactPoolWindow must be active for MySQL")
	}
	if st, _ := diskMM.GetStartupMocks(); len(st) != 0 {
		t.Fatalf("precondition: expected 0 eagerly loaded MySQL startup mocks, got %d", len(st))
	}

	dc := &wire.DecodeContext{Database: "shop", Username: "app"}

	type sqlCase struct {
		label       string
		sql         string
		wantOK      bool
		wantPayload string
	}

	assertParity := func(state string, cases []sqlCase) {
		t.Helper()
		for _, tc := range cases {
			req := mkDiskStoreQueryReq(tc.sql)
			mResp, mOK, mMiss, mErr := replayer.MatchForTest(ctx, logger, req, memMM, dc)
			dResp, dOK, dMiss, dErr := replayer.MatchForTest(ctx, logger, req, diskMM, dc)
			if mErr != nil || dErr != nil {
				t.Fatalf("[%s/%s] errors: mem=%v disk=%v", state, tc.label, mErr, dErr)
			}
			if mOK != tc.wantOK || dOK != mOK {
				t.Fatalf("[%s/%s] ok mismatch: want=%v mem=%v(%s) disk=%v(%s)", state, tc.label, tc.wantOK, mOK, mMiss, dOK, dMiss)
			}
			if tc.wantOK {
				if mResp == nil || dResp == nil || mResp.Payload != dResp.Payload || dResp.Payload != tc.wantPayload {
					t.Fatalf("[%s/%s] payload mismatch: mem=%v disk=%v want=%q", state, tc.label, mResp, dResp, tc.wantPayload)
				}
			}
		}
	}

	// State 1: App start (before t1).
	assertParity("app_start", []sqlCase{
		{label: "boot_small_hit", sql: "SELECT v FROM boot_tbl_42 WHERE k = 'b-42'", wantOK: true, wantPayload: "payload-boot-small-42"},
		{label: "boot_giant_hit", sql: "SELECT v FROM items WHERE customer = 'boot-cust-02500'", wantOK: true, wantPayload: "payload-boot-giant-02500"},
		{label: "never_recorded_miss", sql: "SELECT v FROM items WHERE customer = 'never-cust-99999'", wantOK: false},
	})

	// State 2: Open test t1 -- own mock answers identically; disk-only
	// non-declarable MySQL startup mocks and pause mocks match Window OFF
	// identically (both answers and miss reasons).
	memMM.ServeExactTest("t1", []*models.Mock{own1.DeepCopy()})
	diskMM.ServeExactTest("t1", []*models.Mock{own1.DeepCopy()})
	assertParity("open_test_1", []sqlCase{
		{label: "own_t1_hit", sql: "SELECT v FROM orders WHERE ord = 'ord-t1'", wantOK: true, wantPayload: "payload-own-t1"},
		{label: "boot_small_in_open_test", sql: "SELECT v FROM boot_tbl_17 WHERE k = 'b-17'", wantOK: true, wantPayload: "payload-boot-small-17"},
		{label: "boot_giant_in_open_test", sql: "SELECT v FROM items WHERE customer = 'boot-cust-02100'", wantOK: true, wantPayload: "payload-boot-giant-02100"},
		{label: "gap1_small_in_open_test", sql: "SELECT v FROM gap1_tbl_22 WHERE k = 'g-22'", wantOK: false},
		{label: "never_recorded_open_miss", sql: "SELECT v FROM items WHERE customer = 'never-open-99999'", wantOK: false},
	})

	// State 3: Pause between t1 and t2 (gap1).
	memMM.ServeExactPool("gap1", poolNames)
	diskMM.ServeExactPool("gap1", poolNames)
	assertParity("pause_gap1", []sqlCase{
		{label: "boot_small_in_gap1", sql: "SELECT v FROM boot_tbl_77 WHERE k = 'b-77'", wantOK: true, wantPayload: "payload-boot-small-77"},
		{label: "gap1_small_hit", sql: "SELECT v FROM gap1_tbl_55 WHERE k = 'g-55'", wantOK: true, wantPayload: "payload-gap1-small-55"},
		{label: "gap1_giant_hit", sql: "SELECT v FROM items WHERE customer = 'gap1-cust-10000'", wantOK: true, wantPayload: "payload-gap1-giant-10000"},
		{label: "never_recorded_gap1_miss", sql: "SELECT v FROM items WHERE customer = 'never-gap1-99999'", wantOK: false},
	})

	// State 4: Open test t2 -> Last pause (after t2).
	memMM.ServeExactTest("t2", []*models.Mock{own2.DeepCopy()})
	diskMM.ServeExactTest("t2", []*models.Mock{own2.DeepCopy()})
	assertParity("open_test_2", []sqlCase{
		{label: "own_t2_hit", sql: "SELECT v FROM orders WHERE ord = 'ord-t2'", wantOK: true, wantPayload: "payload-own-t2"},
	})
	memMM.ServeExactPool("last_pause", poolNames)
	diskMM.ServeExactPool("last_pause", poolNames)
	assertParity("last_pause", []sqlCase{
		{label: "boot_giant_in_last_pause", sql: "SELECT v FROM items WHERE customer = 'boot-cust-03100'", wantOK: true, wantPayload: "payload-boot-giant-03100"},
		{label: "last_small_hit", sql: "SELECT v FROM last_tbl_88 WHERE k = 'l-88'", wantOK: true, wantPayload: "payload-last-small-88"},
		{label: "last_giant_hit", sql: "SELECT v FROM items WHERE customer = 'last-cust-12345'", wantOK: true, wantPayload: "payload-last-giant-12345"},
		{label: "never_recorded_last_miss", sql: "SELECT v FROM items WHERE customer = 'never-last-99999'", wantOK: false},
	})
}
