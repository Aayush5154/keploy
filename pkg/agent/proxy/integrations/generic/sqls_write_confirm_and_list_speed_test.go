package generic_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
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

func TestSQLServer_GapAndOpen_LaterPauseAndFutureTestOwned_AndNoForeignOwnLeak(t *testing.T) {
	recTS := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(10 * time.Minute)
	day := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	// Build 6 pauses of recorded customers (pauses 1..3 staged in active pool;
	// pauses 4..6 only in the full recorded set) plus test-4's 5 own recordings.
	var stagedPool []*models.Mock
	var stagedNames []string
	var fullRecorded []*models.Mock
	for p := 1; p <= 6; p++ {
		baseOff := time.Duration(p*20+2) * time.Second
		for i := 0; i < 15; i++ {
			idNum := p*100 + i + 1
			cust := r29MakeUUID("31000001", idNum)
			reqPart := fmt.Sprintf(`"request_id":%q`, r29MakeUUID("61000001", idNum))
			m := mkFinalReviewBinMock(
				fmt.Sprintf("sqls-p%d-%03d", p, i),
				buildSQLSOpenJSONFilterRPC(reqPart, cust, day),
				mkSQLSRowU32Resp(uint16(idNum), uint32(3000000+idNum)),
				recTS.Add(baseOff+time.Duration(i)*10*time.Millisecond),
				models.LifetimeSession,
			)
			fullRecorded = append(fullRecorded, m)
			if p <= 3 {
				stagedPool = append(stagedPool, m)
			}
		}
	}
	t1Own := mkFinalReviewBinMock("sqls-t1", []byte("SQLS-T1"), []byte("OK"), recTS.Add(10*time.Second), models.LifetimePerTest)
	t2Own := mkFinalReviewBinMock("sqls-t2", []byte("SQLS-T2"), []byte("OK"), recTS.Add(30*time.Second), models.LifetimePerTest)
	t3Own := mkFinalReviewBinMock("sqls-t3", []byte("SQLS-T3"), []byte("OK"), recTS.Add(50*time.Second), models.LifetimePerTest)
	var t4Own []*models.Mock
	for i := 0; i < 5; i++ {
		cust := r29MakeUUID("10000004", i+1)
		reqPart := fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("62000001", i+1))
		m := mkFinalReviewBinMock(
			fmt.Sprintf("sqls-t4-own-%d", i),
			buildSQLSOpenJSONFilterRPC(reqPart, cust, day),
			mkSQLSRowU32Resp(uint16(400+i), uint32(1700040+i)),
			recTS.Add(70*time.Second+time.Duration(i)*10*time.Millisecond),
			models.LifetimePerTest,
		)
		t4Own = append(t4Own, m)
		fullRecorded = append(fullRecorded, m)
	}
	allOwn := append([]*models.Mock{t1Own, t2Own, t3Own}, t4Own...)

	mm := proxy.NewMockManager(nil, nil, logger)
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	seedGenericPauseSchedule(mm, recTS, []time.Duration{
		10 * time.Second, 30 * time.Second, 50 * time.Second, 70 * time.Second,
		90 * time.Second, 110 * time.Second,
	}, 5*time.Second)
	mm.SetMocksWithWindow(allOwn, fullRecorded, models.BaseTime, recTS.Add(time.Hour))
	mm.ServeExactTest("test-1", []*models.Mock{t1Own})
	mm.ServeExactPool("after-test-1", stagedNames)
	mm.ServeExactTest("test-2", []*models.Mock{t2Own})
	mm.ServeExactPool("after-test-2", stagedNames)
	mm.ServeExactTest("test-3", []*models.Mock{t3Own})
	mm.ServeExactPool("after-test-3", stagedNames)

	// 1. Gap (after-test-3): later-pause customer (pause 5, not in stagedNames) MUST return its own row.
	liveP5 := buildSQLSOpenJSONFilterRPC(
		fmt.Sprintf(`"request_id":%q`, r29MakeUUID("69000001", 505)),
		r29MakeUUID("31000001", 505),
		day,
	)
	if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveP5}, mm); err != nil || !ok || len(resp) == 0 {
		t.Fatalf("gap later-pause customer #505 want matched, got ok=%v len=%d err=%v", ok, len(resp), err)
	}

	// 2. Gap (after-test-3): test-4's 5 own recordings with new request_ids[0] MUST answer 5/5 AND stay repeatable 20/20.
	for round := 0; round < 4; round++ {
		for i := 0; i < 5; i++ {
			liveOwn := buildSQLSOpenJSONFilterRPC(
				fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("69000002", round*10+i+1)),
				r29MakeUUID("10000004", i+1),
				day,
			)
			if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveOwn}, mm); err != nil || !ok || len(resp) == 0 {
				t.Fatalf("gap test-4 own #%d round %d want matched, got ok=%v err=%v", i, round, ok, err)
			}
		}
	}

	// 3. Open test-4:
	//    (a) Rule A: recorded later-pause customer #605 MUST return its OWN row (never stealing t4Own).
	//    (b) Rule B1/B2: once t4Own's 5 own recordings are answered, a 6th call with a never-recorded
	//        customer UUID MUST refuse (zero foreign leaks).
	mm.ServeExactTest("test-4", t4Own)
	liveP6 := buildSQLSOpenJSONFilterRPC(
		fmt.Sprintf(`"request_id":%q`, r29MakeUUID("69000004", 605)),
		r29MakeUUID("31000001", 605),
		day,
	)
	if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveP6}, mm); err != nil || !ok || len(resp) == 0 {
		t.Fatalf("open test-4 later-pause customer #605 want matched, got ok=%v respLen=%d err=%v", ok, len(resp), err)
	} else if got := decodeGenericRespData(t, resp); !bytes.Equal([]byte(got), mkSQLSRowU32Resp(605, 3000605)) {
		t.Fatalf("open test-4 recorded customer #605 got wrong row (stole t4Own?): %q", got)
	}
	for i := 0; i < 5; i++ {
		liveOwnOpen := buildSQLSOpenJSONFilterRPC(
			fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("69000005", i+1)),
			r29MakeUUID("10000004", i+1),
			day,
		)
		if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveOwnOpen}, mm); err != nil || !ok || len(resp) == 0 {
			t.Fatalf("open test-4 own #%d want matched, got ok=%v err=%v", i, ok, err)
		}
	}
	liveForeign := buildSQLSOpenJSONFilterRPC(
		fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("69000003", 1)),
		r29MakeUUID("89999999", 1),
		day,
	)
	if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{liveForeign}, mm); err == nil && ok && len(resp) > 0 {
		t.Fatalf("open test-4 never-recorded customer after own spent leaked foreign recording: %q", decodeGenericRespData(t, resp))
	}
}

func TestSQLServer_NewPodNameAndMasked_NeverFalseRefused_0431(t *testing.T) {
	recTS := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(10 * time.Minute)
	day := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	// Pool > 256: 260 regular customers + 1 single-recording pod read + 1 noise-marked read.
	pool := make([]*models.Mock, 0, 265)
	names := make([]string, 0, 265)
	for i := 1; i <= 260; i++ {
		m := mkFinalReviewBinMock(
			fmt.Sprintf("pod-bg-%04d", i),
			buildSQLSOpenJSONFilterRPC(fmt.Sprintf(`"request_id":%q`, r29MakeUUID("63000001", i)), r29MakeUUID("33000001", i), day),
			mkSQLSRowU32Resp(uint16(i), uint32(3300000+i)),
			recTS.Add(15*time.Second+time.Duration(i)*time.Millisecond),
			models.LifetimeSession,
		)
		pool = append(pool, m)
		names = append(names, m.Name)
	}
	podSQL := func(pod string) []byte {
		return buildTDSPauseRPC(
			"SELECT lock_state FROM job_locks WHERE host = @p1 AND tenant = @p2",
			"@p1 nvarchar(128),@p2 nvarchar(64)",
			[]string{"@p1", "@p2"},
			[]string{pod, "orders-prod"},
		)
	}
	podMock := mkFinalReviewBinMock("pod-single-rec", podSQL("api-server-7b9d4c6f5-xk2p9"), mkSQLSRowU32Resp(900, 42), recTS.Add(16*time.Second), models.LifetimeSession)
	pool = append(pool, podMock)
	names = append(names, podMock.Name)

	t1 := mkFinalReviewBinMock("pod-t1", []byte("POD-T1"), []byte("OK"), recTS.Add(5*time.Second), models.LifetimePerTest)
	mm := proxy.NewMockManager(nil, nil, logger)
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	seedGenericPauseSchedule(mm, recTS, []time.Duration{5 * time.Second, 30 * time.Second}, 5*time.Second)
	mm.SetMocksWithWindow([]*models.Mock{t1}, pool, models.BaseTime, recTS.Add(time.Hour))
	mm.ServeExactTest("test-1", []*models.Mock{t1})
	mm.ServeExactPool("after-test-1", names)

	// New pod name on 1-recording shape in >256 pool MUST fall through and be answered (cc1 B1 + INBOX 04:31 #2 Q-C).
	if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{podSQL("api-server-7b9d4c6f5-mn8q4")}, mm); err != nil || !ok || len(resp) == 0 {
		t.Fatalf("new pod name on 1-rec shape in >256 pool MUST be answered, got ok=%v len=%d err=%v", ok, len(resp), err)
	}
}

func TestSQLServer_Q17_AllDoors_SeededRandomParity_OnVsOff(t *testing.T) {
	recTS := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(24 * time.Hour)
	recDay := "2026-12-28"
	liveDay := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	type stepOut struct {
		ok   bool
		resp string
	}
	runSeq := func(t *testing.T, poolSize int, openTest bool, bypassBodyKey bool) []stepOut {
		t.Helper()
		prev := generic.SetGenericBodyKeyBypassForTest(bypassBodyKey)
		defer generic.SetGenericBodyKeyBypassForTest(prev)

		pool := make([]*models.Mock, 0, poolSize+16)
		names := make([]string, 0, poolSize+16)
		for i := 1; i <= poolSize; i++ {
			reqPart := fmt.Sprintf(`"request_id":%q`, r29MakeUUID("71000001", i))
			if i%2 == 0 {
				reqPart = fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("71000001", i))
			}
			m := mkFinalReviewBinMock(
				fmt.Sprintf("q17-r-%04d", i),
				buildSQLSOpenJSONFilterRPC(reqPart, r29MakeUUID("41000001", i), recDay),
				mkSQLSRowU32Resp(uint16(i), uint32(4100000+i)),
				recTS.Add(15*time.Second+time.Duration(i)*time.Millisecond),
				models.LifetimeSession,
			)
			pool = append(pool, m)
			names = append(names, m.Name)
		}
		// 1-recording pod shape + 1 masked read + 8 list writes.
		podReq := func(pod string) []byte {
			return buildTDSPauseRPC(
				"SELECT lock_state FROM job_locks WHERE host = @p1 AND tenant = @p2",
				"@p1 nvarchar(128),@p2 nvarchar(64)",
				[]string{"@p1", "@p2"},
				[]string{pod, "q17-app"},
			)
		}
		mPod := mkFinalReviewBinMock("q17-pod-1", podReq("svc-6d8f9c7b4-abc12"), mkSQLSRowU32Resp(910, 77), recTS.Add(16*time.Second), models.LifetimeSession)
		pool = append(pool, mPod)
		names = append(names, mPod.Name)

		mMasked := mkFinalReviewBinMock(
			"q17-masked-1",
			buildSQLSOpenJSONFilterRPC(fmt.Sprintf(`"request_id":%q`, r29MakeUUID("71000099", 1)), r29MakeUUID("41009999", 1), recDay),
			mkSQLSRowU32Resp(911, 9999),
			recTS.Add(17*time.Second),
			models.LifetimeSession,
		)
		mMasked.Noise = []string{"body"}
		pool = append(pool, mMasked)
		names = append(names, mMasked.Name)

		for w := 1; w <= 8; w++ {
			mw := mkFinalReviewBinMock(
				fmt.Sprintf("q17-w-%02d", w),
				buildSQLSOrdersOutputInsertRPC(r29MakeUUID("72000001", w), r29MakeUUID("42000001", w), r29MakeUUID("42000002", w), recDay),
				mkSQLSRowU32Resp(uint16(920+w), uint32(2000000+w)),
				recTS.Add(18*time.Second+time.Duration(w)*time.Millisecond),
				models.LifetimeSession,
			)
			pool = append(pool, mw)
			names = append(names, mw.Name)
		}

		t1 := mkFinalReviewBinMock("q17-t1", []byte("Q17-T1"), []byte("OK"), recTS.Add(5*time.Second), models.LifetimePerTest)
		t2 := mkFinalReviewBinMock("q17-t2", []byte("Q17-T2"), []byte("OK"), recTS.Add(30*time.Second), models.LifetimePerTest)

		mm := proxy.NewMockManager(nil, nil, logger)
		t.Cleanup(mm.Close)
		mm.SetExactMatching(true)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		seedGenericPauseSchedule(mm, recTS, []time.Duration{5 * time.Second, 30 * time.Second}, 5*time.Second)
		mm.SetMocksWithWindow([]*models.Mock{t1, t2}, pool, models.BaseTime, recTS.Add(time.Hour))
		mm.ServeExactTest("test-1", []*models.Mock{t1})
		mm.ServeExactPool("after-test-1", names)
		if openTest {
			mm.ServeExactTest("test-2", []*models.Mock{t2})
		}

		rng := rand.New(rand.NewSource(20261229))
		const steps = 28
		out := make([]stepOut, steps)
		for s := 0; s < steps; s++ {
			var req []byte
			switch rng.Intn(6) {
			case 0: // recorded customer with new request_id + moved date
				id := 1 + rng.Intn(poolSize)
				rp := fmt.Sprintf(`"request_id":%q`, r29MakeUUID("75000001", s+1))
				if id%2 == 0 {
					rp = fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("75000001", s+1))
				}
				req = buildSQLSOpenJSONFilterRPC(rp, r29MakeUUID("41000001", id), liveDay)
			case 1: // never-recorded customer UUID + moved date
				req = buildSQLSOpenJSONFilterRPC(fmt.Sprintf(`"request_id":%q`, r29MakeUUID("75000002", s+1)), r29MakeUUID("89000001", s+1), liveDay)
			case 2: // 1-recording shape with new pod name
				req = podReq(fmt.Sprintf("svc-6d8f9c7b4-live%02d", s))
			case 3: // list write with new UUIDs + moved date
				req = buildSQLSOrdersOutputInsertRPC(r29MakeUUID("75000003", s+1), r29MakeUUID("88000001", s+1), r29MakeUUID("88000002", s+1), liveDay)
			case 4: // recorded customer on same day
				id := 1 + rng.Intn(poolSize)
				rp := fmt.Sprintf(`"request_id":%q`, r29MakeUUID("75000004", s+1))
				if id%2 == 0 {
					rp = fmt.Sprintf(`"request_ids":[%q]`, r29MakeUUID("75000004", s+1))
				}
				req = buildSQLSOpenJSONFilterRPC(rp, r29MakeUUID("41000001", id), recDay)
			default: // exact masked read customer with new request_id
				req = buildSQLSOpenJSONFilterRPC(fmt.Sprintf(`"request_id":%q`, r29MakeUUID("75000005", s+1)), r29MakeUUID("41009999", 1), liveDay)
			}
			ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{req}, mm)
			if err != nil {
				t.Fatalf("step %d err: %v", s, err)
			}
			out[s] = stepOut{ok: ok, resp: decodeGenericRespData(t, resp)}
		}
		return out
	}

	for _, poolSize := range []int{80, 300} {
		for _, openTest := range []bool{false, true} {
			state := "gap"
			if openTest {
				state = "open"
			}
			t.Run(fmt.Sprintf("n%d_%s", poolSize, state), func(t *testing.T) {
				onRes := runSeq(t, poolSize, openTest, false)
				offRes := runSeq(t, poolSize, openTest, true)
				for i := range onRes {
					if onRes[i] != offRes[i] {
						t.Fatalf("n%d/%s step %d parity mismatch: ON=%+v OFF=%+v", poolSize, state, i, onRes[i], offRes[i])
					}
				}
			})
		}
	}
}

func TestSQLServer_OpenTest_NewAccountID_AllDifferent_OwnOnceThenRefuse_0455(t *testing.T) {
	recTS := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := recTS.Add(10 * time.Minute)
	day := "2026-12-29"
	logger := zap.NewNop()
	ctx := context.Background()

	mkAcctReq := func(acctUUID string) []byte {
		return buildTDSPauseRPC(
			fmt.Sprintf("SELECT id, status FROM dbo.accounts WHERE account_id = @p1 AND '%s' = @p2", day),
			"@p1 nvarchar(64),@p2 nvarchar(16)",
			[]string{"@p1", "@p2"},
			[]string{acctUUID, day},
		)
	}

	// Pool > 256: 260 distinct app-made account IDs in background (all different).
	pool := make([]*models.Mock, 0, 260)
	for i := 1; i <= 260; i++ {
		pool = append(pool, mkFinalReviewBinMock(
			fmt.Sprintf("b1-bg-%03d", i),
			mkAcctReq(r29MakeUUID("51000001", i)),
			mkSQLSRowU32Resp(uint16(100+i), uint32(5100000+i)),
			recTS.Add(time.Duration(i)*10*time.Millisecond),
			models.LifetimeSession,
		))
	}
	// Open test has 2 own recordings with distinct app-made account IDs.
	own := []*models.Mock{
		mkFinalReviewBinMock("b1-own-1", mkAcctReq(r29MakeUUID("52000001", 1)), mkSQLSRowU32Resp(901, 5200001), recTS.Add(10*time.Second), models.LifetimePerTest),
		mkFinalReviewBinMock("b1-own-2", mkAcctReq(r29MakeUUID("52000001", 2)), mkSQLSRowU32Resp(902, 5200002), recTS.Add(10*time.Second+10*time.Millisecond), models.LifetimePerTest),
	}

	mm := proxy.NewMockManager(nil, nil, logger)
	t.Cleanup(mm.Close)
	mm.SetExactMatching(true)
	mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
	mm.SetMocksWithWindow(own, pool, models.BaseTime, recTS.Add(time.Hour))
	mm.ServeExactTest("test-b1", own)

	// Calls 1..2 with brand-new app-made account IDs: open test's own recordings served once each in order.
	for i := 1; i <= 2; i++ {
		ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkAcctReq(r29MakeUUID("59990001", i))}, mm)
		if err != nil || !ok || len(resp) == 0 {
			t.Fatalf("call %d with new app-made account_id want own served, got ok=%v err=%v", i, ok, err)
		}
	}
	// Call 3 (after own recordings exhausted): MUST refuse at once!
	if ok, resp, err := generic.FuzzyMatchForTest(ctx, logger, [][]byte{mkAcctReq(r29MakeUUID("59990001", 3))}, mm); err == nil && ok && len(resp) > 0 {
		t.Fatalf("call 3 after own recordings exhausted must refuse, got %q", decodeGenericRespData(t, resp))
	}
}
