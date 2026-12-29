package generic_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/generic"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

func mkSQLSRowU32Resp(spid uint16, val uint32) []byte {
	pkt := mkTDSDonePlainResp(spid)
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], val)
	pkt = append(pkt, 0xd1, b[0], b[1], b[2], b[3])
	binary.BigEndian.PutUint16(pkt[2:4], uint16(len(pkt)))
	return pkt
}

func buildSQLSOrdersOutputInsertRPC(reqID, line1, line2, day string) []byte {
	body := fmt.Sprintf(`{"request_id":%q,"lines":[{"warehouse":"eu","line_id":%q},{"warehouse":"us","line_id":%q}]}`, reqID, line1, line2)
	return buildTDSPauseRPC(
		fmt.Sprintf("INSERT INTO orders(body) OUTPUT INSERTED.no SELECT @p1 WHERE '%s' = @p2", day),
		"@p1 nvarchar(4000),@p2 nvarchar(16)",
		[]string{"@p1", "@p2"},
		[]string{body, day},
	)
}

func buildSQLSOpenJSONFilterRPC(reqPart, custUUID, day string) []byte {
	body := fmt.Sprintf(`{%s,"filters":[{"field":"customer_id","value":%q},{"field":"status","value":"open"}]}`, reqPart, custUUID)
	return buildTDSPauseRPC(
		fmt.Sprintf("SELECT o.value FROM own o JOIN OPENJSON(@p1, '$.filters') WITH (field NVARCHAR(32), value NVARCHAR(64)) f ON o.id = f.value AND f.field = N'customer_id' WHERE '%s' = @p2", day),
		"@p1 nvarchar(4000),@p2 nvarchar(16)",
		[]string{"@p1", "@p2"},
		[]string{body, day},
	)
}

func TestSQLServer_OutputInsertedListWrites_ConfirmedBothStates(t *testing.T) {
	recTS := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(10 * time.Minute)
	day := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	runCase := func(t *testing.T, repeatedCustomer bool, openTest bool, callers int, seq int) {
		t.Helper()
		const perPause = 30
		const numPauses = 4 // pauses 0..3 across 3 tests
		pool := make([]*models.Mock, 0, perPause*numPauses)
		names := make([]string, 0, perPause*numPauses)
		tOwn := make([]*models.Mock, 0, 3)
		for ti := 1; ti <= 3; ti++ {
			tm := mkFinalReviewBinMock(
				fmt.Sprintf("sqls-own-t%d", ti),
				[]byte(fmt.Sprintf("SQLS-OWN-T%d", ti)),
				[]byte("OK"),
				recTS.Add(time.Duration(ti*20-10)*time.Second),
				models.LifetimePerTest,
			)
			tOwn = append(tOwn, tm)
		}
		orderNo := 1600001
		for p := 0; p < numPauses; p++ {
			baseOff := time.Duration(p*20+2) * time.Second
			for i := 0; i < perPause; i++ {
				idIdx := p*perPause + i + 1
				line1 := r29MakeUUID("16000001", 1)
				line2 := r29MakeUUID("16000002", 1)
				if !repeatedCustomer {
					line1 = r29MakeUUID("20000001", idIdx)
					line2 = r29MakeUUID("20000002", idIdx)
				}
				reqUUID := r29MakeUUID("60000001", idIdx)
				m := mkFinalReviewBinMock(
					fmt.Sprintf("sqls-order-p%d-%03d", p, i),
					buildSQLSOrdersOutputInsertRPC(reqUUID, line1, line2, day),
					mkSQLSRowU32Resp(uint16(idIdx), uint32(orderNo)),
					recTS.Add(baseOff+time.Duration(i)*10*time.Millisecond),
					models.LifetimeSession,
				)
				orderNo++
				pool = append(pool, m)
				names = append(names, m.Name)
			}
		}

		mm := proxy.NewMockManager(nil, nil, logger)
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		seedGenericPauseSchedule(mm, recTS, []time.Duration{10 * time.Second, 30 * time.Second, 50 * time.Second}, 5*time.Second)
		mm.SetMocksWithWindow(tOwn, pool, models.BaseTime, recTS.Add(time.Hour))

		// Advance through tests 1, 2, 3 (verifies guard survives >=3 tests in a row).
		mm.ServeExactTest("test-1", []*models.Mock{tOwn[0]})
		mm.ServeExactPool("after-test-1", names)
		mm.ServeExactTest("test-2", []*models.Mock{tOwn[1]})
		mm.ServeExactPool("after-test-2", names)
		mm.ServeExactTest("test-3", []*models.Mock{tOwn[2]})
		if !openTest {
			mm.ServeExactPool("after-test-3", names)
		}

		var okCnt atomic.Int64
		var wg sync.WaitGroup
		for c := 0; c < callers; c++ {
			c := c
			wg.Add(1)
			go func() {
				defer wg.Done()
				for s := 0; s < seq; s++ {
					idx := c*seq + s + 1
					live := buildSQLSOrdersOutputInsertRPC(
						r29MakeUUID("65000001", idx),
						r29MakeUUID("89000001", idx),
						r29MakeUUID("89000002", idx),
						day,
					)
					ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{live}, mm)
					if err == nil && ok && len(resp) > 0 {
						okCnt.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		want := int64(callers * seq)
		if got := okCnt.Load(); got != want {
			t.Fatalf("repeated=%v open=%v %dx%d: confirmed=%d want=%d", repeatedCustomer, openTest, callers, seq, got, want)
		}
	}

	t.Run("onew_gap_1x5", func(t *testing.T) { runCase(t, true, false, 1, 5) })
	t.Run("onew_gap_40x1", func(t *testing.T) { runCase(t, true, false, 40, 1) })
	t.Run("onew_open_1x5", func(t *testing.T) { runCase(t, true, true, 1, 5) })
	t.Run("onew_open_40x1", func(t *testing.T) { runCase(t, true, true, 40, 1) })
	t.Run("neww_gap_1x40", func(t *testing.T) { runCase(t, false, false, 1, 40) })
	t.Run("neww_gap_40x1", func(t *testing.T) { runCase(t, false, false, 40, 1) })
	t.Run("neww_open_1x40", func(t *testing.T) { runCase(t, false, true, 1, 40) })
	t.Run("neww_open_40x1", func(t *testing.T) { runCase(t, false, true, 40, 1) })
}

func TestSQLServer_OpenJSONListRead_RequestIDsAndBigSetFastRefuse(t *testing.T) {
	recTS := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(10 * time.Minute)
	day := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	const nRecs = 300
	pool := make([]*models.Mock, 0, nRecs)
	names := make([]string, 0, nRecs)
	for i := 1; i <= nRecs; i++ {
		cust := r29MakeUUID("30000001", i)
		reqPart := fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("60000001", i))
		m := mkFinalReviewBinMock(
			fmt.Sprintf("sqls-read-%04d", i),
			buildSQLSOpenJSONFilterRPC(reqPart, cust, day),
			mkSQLSRowU32Resp(uint16(i), uint32(3000000+i)),
			recTS.Add(15*time.Second+time.Duration(i)*time.Millisecond),
			models.LifetimeSession,
		)
		pool = append(pool, m)
		names = append(names, m.Name)
	}
	t1Own := mkFinalReviewBinMock("sqls-r-t1", []byte("SQLS-R-T1"), []byte("OK"), recTS.Add(5*time.Second), models.LifetimePerTest)
	t2Own := mkFinalReviewBinMock("sqls-r-t2", []byte("SQLS-R-T2"), []byte("OK"), recTS.Add(30*time.Second), models.LifetimePerTest)

	mm := proxy.NewMockManager(nil, nil, logger)
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	seedGenericPauseSchedule(mm, recTS, []time.Duration{5 * time.Second, 30 * time.Second}, 5*time.Second)
	mm.SetMocksWithWindow([]*models.Mock{t1Own, t2Own}, pool, models.BaseTime, recTS.Add(time.Hour))
	mm.ServeExactTest("test-1", []*models.Mock{t1Own})
	mm.ServeExactPool("after-test-1", names)
	mm.ServeExactTest("test-2", []*models.Mock{t2Own})

	// 1. Recorded customer #150 with new UUID inside "request_ids":[...] MUST match #150.
	liveRec := buildSQLSOpenJSONFilterRPC(
		fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("65000001", 150)),
		r29MakeUUID("30000001", 150),
		day,
	)
	ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveRec}, mm)
	if err != nil || !ok || len(resp) == 0 {
		t.Fatalf("recorded customer #150 with new request_ids[0] want matched, got ok=%v len=%d err=%v", ok, len(resp), err)
	}

	// 2. Never-recorded customers (40 concurrent callers) on >256-rec open pool MUST refuse in O(1) with 0 fallback scans.
	generic.ResetGenericBodyKeyStats()
	var refusedCnt atomic.Int64
	var wg sync.WaitGroup
	for c := 0; c < 40; c++ {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			liveUnk := buildSQLSOpenJSONFilterRPC(
				fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("65000002", c+1)),
				r29MakeUUID("89990001", c+1),
				day,
			)
			okU, _, errU := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveUnk}, mm)
			if errU == nil && !okU {
				refusedCnt.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := refusedCnt.Load(); got != 40 {
		t.Fatalf("never-recorded open-test 40 callers: refused=%d want=40", got)
	}
	st := generic.GetGenericBodyKeyStatsSnapshot()
	if st.Builds > 1 || st.CandidateLoads > 0 {
		t.Fatalf("never-recorded open-test >256 pool must refuse in O(1) without candidate loads: builds=%d loads=%d misses=%d", st.Builds, st.CandidateLoads, st.KeyMisses)
	}

	// 3. Between tests (gap): recorded customer #151 with new request_ids[0] MUST match, and 40 never-recorded callers MUST refuse in O(1).
	mm.ServeExactPool("after-test-2", names)
	liveRecGap := buildSQLSOpenJSONFilterRPC(
		fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("65000003", 151)),
		r29MakeUUID("30000001", 151),
		day,
	)
	if okG, respG, errG := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveRecGap}, mm); errG != nil || !okG || len(respG) == 0 {
		t.Fatalf("gap recorded customer #151 with new request_ids[0] want matched, got ok=%v len=%d err=%v", okG, len(respG), errG)
	}
	generic.ResetGenericBodyKeyStats()
	var gapRefused atomic.Int64
	for c := 0; c < 40; c++ {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			liveUnkGap := buildSQLSOpenJSONFilterRPC(
				fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("65000004", c+1)),
				r29MakeUUID("89990002", c+1),
				day,
			)
			if okU, _, errU := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveUnkGap}, mm); errU == nil && !okU {
				gapRefused.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := gapRefused.Load(); got != 40 {
		t.Fatalf("never-recorded gap 40 callers: refused=%d want=40", got)
	}
	stGap := generic.GetGenericBodyKeyStatsSnapshot()
	if stGap.Builds > 1 || stGap.CandidateLoads > 0 {
		t.Fatalf("never-recorded gap >256 pool must refuse in O(1) without candidate loads: builds=%d loads=%d misses=%d", stGap.Builds, stGap.CandidateLoads, stGap.KeyMisses)
	}
}
