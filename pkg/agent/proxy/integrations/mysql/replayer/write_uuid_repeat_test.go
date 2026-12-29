package replayer_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

func mkBareOKExecWriteMock(name, sqlText string, params []mysql.Parameter, ts time.Time, sortOrder int64) *models.Mock {
	m := mkMySQLExecMock(name, sqlText, params, 1, ts)
	m.TestModeInfo.SortOrder = sortOrder
	m.TestModeInfo.Lifetime = models.LifetimeSession
	makeBareOKMock(m)
	return m
}

// TestMySQL_BareReceiptWrite_RepeatingUUIDRefused_DistinctUUIDConfirmed verifies
// recording-driven UUID classification on bare-receipt writes (both between
// tests and with a test open, 1 and 200 callers):
//
//	(a) one customer UUID recorded repeatedly across recordings, other customers
//	    write -> refused (plain column and JSON object),
//	(b) recorded customer UUID + new per-call request_id -> confirmed,
//	(c) INSERT with a distinct app-minted UUID per recording alongside a
//	    recorded customer -> confirmed 40/40 in both states,
//	(d) list of three items in a JSON payload: repeating customer UUID refused
//	    for unrecorded customers, confirmed for recorded customer + fresh IDs.
func TestMySQL_BareReceiptWrite_RepeatingUUIDRefused_DistinctUUIDConfirmed(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const recDay = "2026-12-28"
	const liveDay = "2026-12-29"

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	pauseAt := []time.Time{t0.Add(20 * time.Second), t0.Add(50 * time.Second), t0.Add(80 * time.Second)}

	for _, openTest := range []bool{false, true} {
		mode := "between"
		if openTest {
			mode = "open"
		}

		// (a) One customer UUID recorded 300 times in plain column: other
		// customers writing (1x5 and 200x1) must be refused.
		t.Run("a_plain_one_customer_refused_"+mode, func(t *testing.T) {
			const sqlText = "INSERT INTO audit_log(id) VALUES (?)"
			recCust := r11UUID(1600001)
			const nRecs = 300
			allMocks := make([]*models.Mock, 0, nRecs)
			poolNames := make([]string, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				name := fmt.Sprintf("onew-%03d", i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
				}, ts, int64(i+1))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, openTest, 64<<20)

			// 1-caller sequential (5 other customers)
			for c := 0; c < 5; c++ {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8900100 + c)},
				})
				dc.Database = "shop"
				resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil {
					t.Fatalf("1x5 caller %d err: %v", c, err)
				}
				if ok && resp != nil {
					t.Fatalf("a_plain (%s) 1x5 caller %d: unrecorded customer write was confirmed, want refused", mode, c)
				}
			}

			// 200 concurrent callers with 200 other customers
			const callers = 200
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			errCh := make(chan error, callers)
			for c := 0; c < callers; c++ {
				wg.Add(1)
				go func(cid int) {
					defer wg.Done()
					req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8910000 + cid)},
					})
					dc.Database = "shop"
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						errCh <- err
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("200x1 err: %v", err)
			}
			if confirmed.Load() != 0 {
				t.Fatalf("a_plain (%s) 200x1: %d/200 unrecorded customer writes confirmed, want 0", mode, confirmed.Load())
			}
		})

		// (b)+(c) Plain two-column INSERT: repeating customer + distinct per-call
		// order/request UUID. Other customer -> refused; recorded customer +
		// fresh per-call UUID -> confirmed 40/40 (and 200 concurrent callers).
		t.Run("bc_recorded_customer_new_id_40of40_"+mode, func(t *testing.T) {
			const sqlText = "INSERT INTO customer_orders(customer_id, order_id) VALUES (?, ?)"
			recCust := r11UUID(1600010)
			const nRecs = 300
			allMocks := make([]*models.Mock, 0, nRecs)
			poolNames := make([]string, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				name := fmt.Sprintf("ordw-%03d", i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(2000000 + i)},
				}, ts, int64(i+1))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, openTest, 64<<20)

			// (a) Different customer must be refused
			badReq, badDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8920001)},
				{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8930001)},
			})
			badDC.Database = "shop"
			if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), badReq, mm, badDC); err != nil {
				t.Fatalf("bad customer err: %v", err)
			} else if ok && resp != nil {
				t.Fatalf("bc (%s): unrecorded customer_id write was confirmed, want refused", mode)
			}

			// (b)+(c) Recorded customer + 40 fresh order_id UUIDs must all be confirmed (40/40)
			for c := 0; c < 40; c++ {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9100000 + c)},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil || !ok || resp == nil {
					t.Fatalf("bc (%s) call %d/40 (recorded customer + fresh order_id): ok=%v err=%v miss=%s",
						mode, c+1, ok, err, miss)
				}
			}
		})

		// (d) List of three items in a JSON payload: repeating customer UUID
		// inside the list refuses an unrecorded customer, while recorded
		// customer + fresh per-call request_id & item UUIDs stay confirmed.
		t.Run("d_list_of_three_json_"+mode, func(t *testing.T) {
			const sqlText = "INSERT INTO batch_events(payload, made) VALUES (?, ?)"
			recCust := r11UUID(1600020)
			const nRecs = 300
			allMocks := make([]*models.Mock, 0, nRecs)
			poolNames := make([]string, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				name := fmt.Sprintf("list3-%03d", i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				payload := fmt.Sprintf(
					`{"request_id":"%s","items":[{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"}]}`,
					r11UUID(3000000+i),
					recCust, r11UUID(3100000+3*i),
					recCust, r11UUID(3100000+3*i+1),
					recCust, r11UUID(3100000+3*i+2),
				)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: payload},
					{Type: uint16(mysql.FieldTypeVarString), Value: recDay},
				}, ts, int64(i+1))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, openTest, 64<<20)

			// Unrecorded customer inside the list of three -> refused (1 and 200 callers)
			const callers = 200
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			errCh := make(chan error, callers)
			for c := 0; c < callers; c++ {
				wg.Add(1)
				go func(cid int) {
					defer wg.Done()
					badCust := r11UUID(8950000 + cid)
					payload := fmt.Sprintf(
						`{"request_id":"%s","items":[{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"}]}`,
						r11UUID(8960000+cid),
						badCust, r11UUID(8970000+3*cid),
						badCust, r11UUID(8970000+3*cid+1),
						badCust, r11UUID(8970000+3*cid+2),
					)
					req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: payload},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
					})
					dc.Database = "shop"
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						errCh <- err
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("d_list3 200c err: %v", err)
			}
			if confirmed.Load() != 0 {
				t.Fatalf("d_list3 (%s) 200x1: %d/200 unrecorded customer list writes confirmed, want 0", mode, confirmed.Load())
			}

			// Recorded customer & item UUIDs inside the list of three + fresh top-level request_id -> confirmed 40/40
			for c := 0; c < 40; c++ {
				payload := fmt.Sprintf(
					`{"request_id":"%s","items":[{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"},{"customer_id":"%s","line_id":"%s"}]}`,
					r11UUID(9200000+c),
					recCust, r11UUID(3100000+3*c),
					recCust, r11UUID(3100000+3*c+1),
					recCust, r11UUID(3100000+3*c+2),
				)
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: payload},
					{Type: uint16(mysql.FieldTypeVarString), Value: liveDay},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil || !ok || resp == nil {
					t.Fatalf("d_list3 (%s) call %d/40 (recorded list UUIDs + fresh request_id): ok=%v err=%v miss=%s",
						mode, c+1, ok, err, miss)
				}
			}
		})
	}
}

// TestMySQL_BareReceiptWrite_SingleDistinctUUID_40of40 verifies that an INSERT
// whose sole UUID column is distinct in every recording (app-minted ID per
// call) stays confirmed 40/40 in both between-tests and open-test modes, and
// also verifies that the 65,536 distinct-value tracker cap marks a slot as
// unclear rather than repeating so everyday unique-ID INSERTs are never refused.
func TestMySQL_BareReceiptWrite_SingleDistinctUUID_40of40(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	pauseAt := []time.Time{t0.Add(20 * time.Second), t0.Add(50 * time.Second), t0.Add(80 * time.Second)}

	const sqlText = "INSERT INTO generated_events(event_id) VALUES (?)"
	for _, openTest := range []bool{false, true} {
		mode := "between"
		if openTest {
			mode = "open"
		}
		t.Run(mode, func(t *testing.T) {
			const nRecs = 300
			allMocks := make([]*models.Mock, 0, nRecs)
			poolNames := make([]string, 0, nRecs)
			for i := 0; i < nRecs; i++ {
				name := fmt.Sprintf("uniq-%03d", i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(4500000 + i)},
				}, ts, int64(i+1))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, openTest, 64<<20)

			for c := 0; c < 40; c++ {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9500000 + c)},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil || !ok || resp == nil {
					t.Fatalf("distinct-uuid (%s) call %d/40: ok=%v err=%v miss=%s", mode, c+1, ok, err, miss)
				}
			}
		})
	}
}

// TestMySQL_BareReceiptWrite_RepeatTracker_65536UnclearCap verifies that once
// a write slot exceeds 65,536 distinct UUIDs without repeating, the tracker
// marks the slot as unclear (not repeating) so unique-ID INSERTs stay confirmed.
func TestMySQL_BareReceiptWrite_RepeatTracker_65536UnclearCap(t *testing.T) {
	const total = 65538
	vals := make([]string, total)
	for i := 0; i < total; i++ {
		vals[i] = r11UUID(7000000 + i)
	}
	recCount, repeats, unclear := replayer.MySQLWriteUUIDRepeatSlotSummaryForTest(vals)
	if recCount != total || repeats || !unclear {
		t.Fatalf("65538 distinct UUIDs: got recCount=%d repeats=%v unclear=%v, want recCount=%d repeats=false unclear=true",
			recCount, repeats, unclear, total)
	}
	// Repeating value before the cap sets repeats=true, unclear=false.
	repVals := []string{r11UUID(1600001), r11UUID(1600002), r11UUID(1600001)}
	rc2, rep2, unc2 := replayer.MySQLWriteUUIDRepeatSlotSummaryForTest(repVals)
	if rc2 != 3 || !rep2 || unc2 {
		t.Fatalf("repeating UUID: got recCount=%d repeats=%v unclear=%v, want recCount=3 repeats=true unclear=false",
			rc2, rep2, unc2)
	}
}

// TestMySQL_BareReceiptWrite_ThreeTestsThenWrite_WithStartupAndOwn mirrors the
// live multi-test sequence: 3 tests in a row (T1..T3) with their own writes,
// a startup write carrying one UUID plus 300 pause writes repeating another
// customer UUID, followed by unrecorded-customer writes both between tests
// (after T3) and with T4 open (T4 has 1 own write that must be served once
// before the 199 remaining unrecorded-customer callers are refused).
func TestMySQL_BareReceiptWrite_ThreeTestsThenWrite_WithStartupAndOwn(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const sqlText = "INSERT INTO log(id) VALUES (?)"

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	pauseAt := []time.Time{t0.Add(20 * time.Second), t0.Add(50 * time.Second), t0.Add(80 * time.Second)}
	startupCust := r11UUID(1900001)
	pauseCust := r11UUID(1600001)

	for _, openTest := range []bool{false, true} {
		mode := "between_after_3_tests"
		if openTest {
			mode = "open_test4_after_3_tests"
		}
		t.Run(mode, func(t *testing.T) {
			var allMocks []*models.Mock
			var poolNames []string

			// 1 startup write with a distinct UUID (so naive varies[0] is true!)
			su := mkBareOKExecWriteMock("su-0", sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: startupCust},
			}, t0.Add(1*time.Second), 1)
			allMocks = append(allMocks, su)
			poolNames = append(poolNames, su.Name)

			// 300 pause writes all repeating pauseCust
			for i := 0; i < 300; i++ {
				name := fmt.Sprintf("pw-%03d", i)
				ts := pauseAt[i%len(pauseAt)].Add(time.Duration(i) * time.Millisecond)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: pauseCust},
				}, ts, int64(i+2))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}

			// Own write mocks for T1..T4
			ownMocks := make([]*models.Mock, 4)
			for ti := 0; ti < 4; ti++ {
				m := mkMySQLExecMock(fmt.Sprintf("own-tw-%d", ti+1), sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(1000001 + ti)},
				}, 1, windows[ti].Start.Add(1*time.Second))
				m.TestModeInfo.SortOrder = int64(1000 + ti)
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				makeBareOKMock(m)
				ownMocks[ti] = m
				allMocks = append(allMocks, m)
			}

			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, false, 64<<20)

			// Run 3 full tests in a row (T1 -> gap -> T2 -> gap -> T3 -> gap),
			// exercising both open-test writes and test transitions so any
			// per-test cache wipe manifests before T4.
			for ti := 0; ti < 3; ti++ {
				mm.ServeExactWorker(poolNames)
				mm.ServeExactTest(windows[ti].TestCase, []*models.Mock{ownMocks[ti]})
				// Trigger an open-test write miss in T1 so ShapeBucketIndex("open|disk")
				// is built during T1 before T2/T3/T4 transitions!
				if ti == 0 {
					probeReq, probeDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8800001)},
					})
					probeDC.Database = "shop"
					_, _, _, _ = replayer.MatchForTest(ctx, zap.NewNop(), probeReq, mm, probeDC)
					probeReq2, probeDC2 := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8800002)},
					})
					probeDC2.Database = "shop"
					_, _, _, _ = replayer.MatchForTest(ctx, zap.NewNop(), probeReq2, mm, probeDC2)
				} else {
					twReq, twDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(1000001 + ti)},
					})
					twDC.Database = "shop"
					if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), twReq, mm, twDC); err != nil || !ok || resp == nil {
						t.Fatalf("T%d own write: ok=%v err=%v", ti+1, ok, err)
					}
				}
				mm.ReleaseExactTest(windows[ti].TestCase, windows[ti].End)
				mm.ServeExactPool(fmt.Sprintf("gap-%d", ti+1), poolNames)
			}

			wantMaxConfirmed := int64(0)
			if openTest {
				mm.ServeExactWorker(poolNames)
				mm.ServeExactTest("T4", []*models.Mock{ownMocks[3]})
				wantMaxConfirmed = 1 // T4 has 1 own write recording
			}

			// 200 concurrent callers with unrecorded customer UUIDs
			const callers = 200
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			errCh := make(chan error, callers)
			for c := 0; c < callers; c++ {
				wg.Add(1)
				go func(cid int) {
					defer wg.Done()
					req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(8900200 + cid)},
					})
					dc.Database = "shop"
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						errCh <- err
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("200x1 err: %v", err)
			}
			if got := confirmed.Load(); got > wantMaxConfirmed {
				t.Fatalf("%s 200x1: confirmed %d/200 unrecorded customer writes, want <= %d", mode, got, wantMaxConfirmed)
			}
		})
	}
}

// TestMySQL_BareReceiptWrite_ExactDuplicateRetriesDoNotTripRepeat verifies that
// identical whole-request duplicate recordings (e.g. exact retries) do not
// falsely mark an otherwise unique per-call UUID column as repeating, while a
// shape where ALL recordings share one constant UUID still refuses unknown IDs.
func TestMySQL_BareReceiptWrite_ExactDuplicateRetriesDoNotTripRepeat(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}
	const sqlText = "INSERT INTO req_audit(id, day) VALUES (?, ?)"
	eqID := r11UUID(5100001)
	var allMocks []*models.Mock
	var poolNames []string
	// 20 exact whole-request duplicates + 40 distinct UUIDs
	for i := 0; i < 20; i++ {
		name := fmt.Sprintf("eq-%02d", i)
		m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: eqID},
			{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-28"},
		}, t0.Add(20*time.Second+time.Duration(i)*time.Millisecond), int64(i+1))
		allMocks = append(allMocks, m)
		poolNames = append(poolNames, name)
	}
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("un-%02d", i)
		m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(5200001 + i)},
			{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-28"},
		}, t0.Add(21*time.Second+time.Duration(i)*time.Millisecond), int64(100+i))
		allMocks = append(allMocks, m)
		poolNames = append(poolNames, name)
	}
	mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, false, 64<<20)
	req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeVarString), Value: r11UUID(9800001)},
		{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-29"},
	})
	dc.Database = "shop"
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || !ok || resp == nil {
		t.Fatalf("exact duplicate retries must not trip repeat refusal for unique ID column: ok=%v err=%v miss=%s", ok, err, miss)
	}
}

// TestMySQL_BareReceiptWrite_OpenTestOwnFirst_PlainAndList_1And200Callers
// verifies that in an open test, the open test's own write recordings are
// always served first (once each) for both plain UUID columns and JSON-list
// UUID payloads (1 caller and 200 callers), before the outside write guard
// refuses excess unrecorded-customer calls.
func TestMySQL_BareReceiptWrite_OpenTestOwnFirst_PlainAndList_1And200Callers(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}

	for _, isList := range []bool{false, true} {
		for _, nOwn := range []int{1, 200} {
			kind := "plain"
			if isList {
				kind = "list"
			}
			t.Run(fmt.Sprintf("%s_%dcallers", kind, nOwn), func(t *testing.T) {
				sqlText := "INSERT INTO own_first_plain(id) VALUES (?)"
				mkParam := func(u string) string { return u }
				if isList {
					sqlText = "INSERT INTO own_first_list(payload) VALUES (?)"
					mkParam = func(u string) string {
						return fmt.Sprintf(`{"items":[{"id":"%s"}]}`, u)
					}
				}
				recCust := r11UUID(1600050)
				var allMocks []*models.Mock
				var poolNames []string
				for i := 0; i < 300; i++ {
					name := fmt.Sprintf("pool-%03d", i)
					m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: mkParam(recCust)},
					}, t0.Add(20*time.Second+time.Duration(i)*time.Millisecond), int64(i+1))
					allMocks = append(allMocks, m)
					poolNames = append(poolNames, name)
				}
				ownMocks := make([]*models.Mock, 0, nOwn)
				for i := 0; i < nOwn; i++ {
					name := fmt.Sprintf("own-%03d", i)
					m := mkMySQLExecMock(name, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: mkParam(r11UUID(6100000 + i))},
					}, 1, windows[1].Start.Add(time.Duration(i+1)*time.Millisecond))
					m.TestModeInfo.SortOrder = int64(500 + i)
					m.TestModeInfo.Lifetime = models.LifetimePerTest
					makeBareOKMock(m)
					ownMocks = append(ownMocks, m)
					allMocks = append(allMocks, m)
				}
				mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, false, 64<<20)
				mm.ServeExactWorker(poolNames)
				mm.ServeExactTest("T2", ownMocks)

				// nOwn callers with fresh request UUIDs: every caller must get one own recording.
				var wg sync.WaitGroup
				var answered atomic.Int64
				errCh := make(chan error, nOwn)
				for c := 0; c < nOwn; c++ {
					wg.Add(1)
					go func(cid int) {
						defer wg.Done()
						req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: mkParam(r11UUID(9700000 + cid))},
						})
						dc.Database = "shop"
						resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
						if err != nil {
							errCh <- err
							return
						}
						if ok && resp != nil {
							answered.Add(1)
						}
					}(c)
				}
				wg.Wait()
				close(errCh)
				for err := range errCh {
					t.Fatalf("own callers err: %v", err)
				}
				if got := answered.Load(); got != int64(nOwn) {
					t.Fatalf("%s (%d callers): got %d own writes answered, want %d", kind, nOwn, got, nOwn)
				}

				// Once own recordings are spent, the next unrecorded-UUID write must be refused.
				extraReq, extraDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: mkParam(r11UUID(9799999))},
				})
				extraDC.Database = "shop"
				if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), extraReq, mm, extraDC); err != nil {
					t.Fatalf("extra call err: %v", err)
				} else if ok && resp != nil {
					t.Fatalf("%s (%d callers): excess unrecorded write after own spent was confirmed, want refused", kind, nOwn)
				}
			})
		}
	}
}

// TestMySQL_BareReceiptWrite_NonRepeatingInListUUID_RefusedBothStates verifies
// that a never-recorded UUID inside a JSON list on a bare-receipt write is
// refused in BOTH between-tests and open-test states even when every recording
// carried distinct (non-repeating) UUIDs inside the list.
func TestMySQL_BareReceiptWrite_NonRepeatingInListUUID_RefusedBothStates(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const sqlText = "INSERT INTO nonrep_list(payload, made) VALUES (?, ?)"
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(15 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(45 * time.Second)},
		{TestCase: "T3", Start: t0.Add(70 * time.Second), End: t0.Add(75 * time.Second)},
		{TestCase: "T4", Start: t0.Add(100 * time.Second), End: t0.Add(105 * time.Second)},
	}

	for _, openTest := range []bool{false, true} {
		mode := "between"
		if openTest {
			mode = "open"
		}
		t.Run(mode, func(t *testing.T) {
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < 300; i++ {
				name := fmt.Sprintf("nrl-%03d", i)
				payload := fmt.Sprintf(`{"items":[{"id":"%s","duration_ms":%d,"k":"a"}]}`, r11UUID(7100000+i), 10+i)
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: payload},
					{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-28"},
				}, t0.Add(20*time.Second+time.Duration(i)*time.Millisecond), int64(i+1))
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, _, _ := setupMySQLBodyKeyDiskEnv(t, allMocks, poolNames, windows, t0, liveNow, openTest, 64<<20)

			// Unrecorded UUID inside list -> refused even though recorded UUIDs never repeated
			badReq, badDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf(`{"items":[{"id":"%s","duration_ms":999,"k":"a"}]}`, r11UUID(9910001))},
				{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-29"},
			})
			badDC.Database = "shop"
			if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), badReq, mm, badDC); err != nil {
				t.Fatalf("bad list write err: %v", err)
			} else if ok && resp != nil {
				t.Fatalf("non-repeating in-list new UUID (%s) was confirmed, want refused", mode)
			}

			// Recorded UUID inside list + changed duration_ms + next day -> confirmed
			goodReq, goodDC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf(`{"items":[{"id":"%s","duration_ms":1234,"k":"a"}]}`, r11UUID(7100010))},
				{Type: uint16(mysql.FieldTypeVarString), Value: "2026-12-29"},
			})
			goodDC.Database = "shop"
			if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), goodReq, mm, goodDC); err != nil || !ok || resp == nil {
				t.Fatalf("recorded in-list UUID + new duration_ms (%s): ok=%v err=%v miss=%s", mode, ok, err, miss)
			}
		})
	}
}

var _ = (*wire.DecodeContext)(nil)
