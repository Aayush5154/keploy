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

// TestMySQL_Commit5_Rule6_CompoundExemptions verifies the shared Rule 6 rest
// exemptions across open tests, pauses, and app start for both COM_QUERY and
// COM_STMT_EXECUTE:
//   - <epoch-ms>-<uuid> (moving millis beside UUID) -> served
//   - uploads/2026/12/29/<uuid> -> uploads/2026/12/30/<uuid> (moving date) -> served
//   - host:api-<hash>-<suffix> pid:<n> (moving pod suffix + <=4-digit pid) -> served
//   - host1-<uuid> -> ci-7-<uuid> (single rest across shape) -> served
//   - cust-a:<uuid>, cust-a:<uuid>, cust-b:<uuid> (with cust-a in earlier test) -> live cust-c:<uuid> refused
func TestMySQL_Commit5_Rule6_CompoundExemptions(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(20 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(50 * time.Second)},
	}

	u1 := "7c9e6679-7425-40de-944b-e07fc1f90ae7"
	u2 := "a81bc81b-dead-4e5d-abff-90865d1e13b1"
	u3 := "3f2504e0-4f89-41d3-9a0c-0305e82c3301"
	u4 := "550e8400-e29b-41d4-a716-446655440000"
	u5 := "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"

	ms1 := t0.Add(11 * time.Second).UnixMilli()
	ms2 := liveNow.Add(11 * time.Second).UnixMilli()

	const execSQL = "INSERT INTO uploads_r39 (obj_key, kind) VALUES (?, ?)"
	const queryFmt = "INSERT INTO uploads_r39 (obj_key, kind) VALUES ('%s', '%s')"

	mkWrite := func(name string, isExec bool, val, kind string, at time.Time, ord int64, perTest, marked bool) *models.Mock {
		var m *models.Mock
		if isExec {
			m = mkBareOKExecWriteMock(name, execSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: val},
				{Type: uint16(mysql.FieldTypeVarString), Value: kind},
			}, at, ord)
			if marked {
				m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
			}
		} else {
			m = mkPauseQueryMock(name, fmt.Sprintf(queryFmt, val, kind), 0, 1, 0x0002, at, nil)
			m.TestModeInfo.SortOrder = ord
			if marked {
				m.Spec.ReqBodyNoise = map[string][]string{"body.query.literals.0": {}}
			}
		}
		m.Spec.Metadata["database"] = "shop"
		m.Spec.Metadata["connID"] = "c1"
		m.TestModeInfo.Lifetime = models.LifetimePerTest
		m.TestModeInfo.IsFiltered = perTest
		return m
	}

	mkLive := func(isExec bool, val, kind string) (mysql.Request, *wire.DecodeContext) {
		if isExec {
			req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: val},
				{Type: uint16(mysql.FieldTypeVarString), Value: kind},
			})
			dc.Database = "shop"
			return req, dc
		}
		req := mysql.Request{PacketBundle: mysql.PacketBundle{
			Header:  &mysql.PacketInfo{Type: "COM_QUERY"},
			Message: &mysql.QueryPacket{Query: fmt.Sprintf(queryFmt, val, kind)},
		}}
		return req, &wire.DecodeContext{Database: "shop"}
	}

	cases := []struct {
		name string
		rec  string
		live string
	}{
		{
			name: "millis_uuid",
			rec:  fmt.Sprintf("%d-%s", ms1, u1),
			live: fmt.Sprintf("%d-%s", ms2, u2),
		},
		{
			name: "dated_upload_path_uuid",
			rec:  "uploads/2026/12/29/" + u1,
			live: "uploads/2026/12/30/" + u2,
		},
		{
			name: "host_pod_pid",
			rec:  "host:api-7d8f9a1b2c-x4k9p pid:412",
			live: "host:api-9a1c3e5f70-m2n8q pid:899",
		},
		{
			name: "hostone_single_rest_uuid",
			rec:  "host1-" + u1,
			live: "ci-7-" + u2,
		},
	}

	strict := replayer.StrictEngineForTest()

	for _, isExec := range []bool{false, true} {
		mode := "com_query"
		if isExec {
			mode = "com_stmt_execute"
		}
		for _, tc := range cases {
			for _, phase := range []string{"open_test", "pause", "app_start"} {
				t.Run(tc.name+"_"+phase+"_"+mode, func(t *testing.T) {
					var m *models.Mock
					switch phase {
					case "open_test":
						m = mkWrite("m1", isExec, tc.rec, "k1", windows[0].Start.Add(time.Second), 1, true, true)
					case "pause":
						m = mkWrite("m1", isExec, tc.rec, "k1", windows[0].End.Add(2*time.Second), 1, false, true)
					case "app_start":
						m = mkWrite("m1", isExec, tc.rec, "k1", t0.Add(2*time.Second), 1, false, true)
					}

					disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 4<<20)
					if err != nil {
						t.Fatalf("NewDiskMocksWithBudget: %v", err)
					}
					t.Cleanup(func() { _ = disk.Close() })
					disk.SetIndexBudget(16 << 20)
					disk.SetSortByReqTime()
					disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
					if err := disk.Add(m); err != nil {
						t.Fatalf("disk.Add: %v", err)
					}
					if err := disk.Flush(); err != nil {
						t.Fatalf("disk.Flush: %v", err)
					}
					disk.Finalize()

					var poolNames []string
					if phase != "open_test" {
						poolNames = []string{m.Name}
					}
					pw, err := proxy.NewExactPoolWindow(disk, 256<<10, poolNames, false, t0, zap.NewNop())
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
					ks := dynamicval.NewKnownSet()
					ks.Freeze()
					mm.SetInboundOrigin(ks, false)

					switch phase {
					case "open_test":
						mm.SetMocksWithWindow([]*models.Mock{m}, nil, windows[0].Start, windows[0].End)
						mm.ServeExactTest("T1", []*models.Mock{m})
					case "pause":
						mm.StageExactBackground("")
						mm.SetMocksWithWindow(nil, []*models.Mock{m}, models.BaseTime, liveNow)
						mm.ServeExactTest("T1", nil)
						mm.ReleaseExactTest("T1", windows[0].End)
						mm.ServeExactPool("p1", poolNames)
					case "app_start":
						mm.StageExactBackground("")
						mm.SetMocksWithWindow(nil, []*models.Mock{m}, models.BaseTime, liveNow)
						mm.ServeExactPool("start", poolNames)
					}

					req, dc := mkLive(isExec, tc.live, "k1")
					resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, mm, dc, strict)
					if err != nil || !ok || resp == nil {
						t.Fatalf("%s/%s/%s: want served, got ok=%v resp=%v err=%v miss=%s", tc.name, phase, mode, ok, resp, err, miss)
					}
				})
			}
		}

		// Negative: 2+ repeating customer rests with earlier-test presence -> new 3rd customer rest refused.
		t.Run("compound_multi_customer_rest_refused_"+mode, func(t *testing.T) {
			t1Mocks := []*models.Mock{
				mkWrite("t1-a", isExec, "cust-a:"+u1, "k1", windows[0].Start.Add(time.Second), 1, true, true),
			}
			t2Mocks := []*models.Mock{
				mkWrite("t2-a1", isExec, "cust-a:"+u2, "k1", windows[1].Start.Add(time.Second), 2, true, true),
				mkWrite("t2-a2", isExec, "cust-a:"+u3, "k1", windows[1].Start.Add(2*time.Second), 3, true, true),
				mkWrite("t2-b1", isExec, "cust-b:"+u4, "k1", windows[1].Start.Add(3*time.Second), 4, true, true),
			}
			all := append(append([]*models.Mock{}, t1Mocks...), t2Mocks...)
			disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 4<<20)
			if err != nil {
				t.Fatalf("NewDiskMocksWithBudget: %v", err)
			}
			t.Cleanup(func() { _ = disk.Close() })
			disk.SetIndexBudget(16 << 20)
			disk.SetSortByReqTime()
			disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)
			for _, m := range all {
				if err := disk.Add(m); err != nil {
					t.Fatalf("disk.Add: %v", err)
				}
			}
			if err := disk.Flush(); err != nil {
				t.Fatalf("disk.Flush: %v", err)
			}
			disk.Finalize()
			mm := proxy.NewMockManager(nil, nil, zap.NewNop())
			t.Cleanup(func() { mm.Close() })
			mm.SetExactMatching(true)
			mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
			mm.SeedRecordedWindows(windows)
			mm.SetRecordedAll(disk.RangeAll)
			mm.SetRecordingSource(disk.RangeKeys)
			mm.SetRecordedOfKind(disk.RangeKind)
			mm.SetMocksWithWindow(t2Mocks, nil, windows[1].Start, windows[1].End)
			mm.ServeExactTest("T2", t2Mocks)
			ks := dynamicval.NewKnownSet()
			ks.Freeze()
			mm.SetInboundOrigin(ks, false)

			reqC, dcC := mkLive(isExec, "cust-c:"+u5, "k1")
			if resp, ok, _, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), reqC, mm, dcC, strict); err != nil || ok || resp != nil {
				t.Fatalf("compound cust-c:<uuid> must REFUSE, got ok=%v resp=%v err=%v", ok, resp, err)
			}
		})
	}
}

// TestMySQL_Commit5_OpenTest_Final1115And1123 verifies the final open-test
// rules (11:15, 11:17, 11:02 #4, 11:04 #3, 11:23 #1) for MySQL across both
// marked and unmarked places:
//   - ordtwice-: app writes its own new order number twice in one test -> served
//   - ordreuse-: T1 creates ORD-1, T2 receives ORD-1 in inbound URL -> T1 served, T2 only counterpart
//   - ordbatchn-: live N1, N1, N2, N2 on recorded ORD-1, ORD-1, ORD-2, ORD-2 -> exact answers 1, 2, 3, 4 in recorded order (both single-stmt and order+line)
//   - custreq-: customer from inbound URL (1 recording per customer) -> unrecorded C refused
//   - three customer forms (cust-a/b/c, cust-24567, cust-20261230-00017): A,A,B in T2 + A in T1 -> live C refused (marked AND unmarked)
//   - ownsess-: T1 1 write S1, T2 2 writes S2 -> live new UUID/ULID/hex served (marked AND unmarked)
func TestMySQL_Commit5_OpenTest_Final1115And1123(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	liveNow := t0.Add(time.Hour)
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(20 * time.Second)},
		{TestCase: "T2", Start: t0.Add(40 * time.Second), End: t0.Add(50 * time.Second)},
	}
	strict := replayer.StrictEngineForTest()

	setupOpenTest := func(t *testing.T, allMocks, openMocks []*models.Mock, openTest string, win models.TestWindow, ks *dynamicval.KnownSet) *proxy.MockManager {
		t.Helper()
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

		mm := proxy.NewMockManager(nil, nil, zap.NewNop())
		t.Cleanup(func() { mm.Close() })
		mm.SetExactMatching(true)
		mm.SetAppClock(func(time.Time) (time.Time, bool) { return liveNow, true })
		mm.SeedRecordedWindows(windows)
		mm.SetRecordedAll(disk.RangeAll)
		mm.SetRecordingSource(disk.RangeKeys)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetMocksWithWindow(openMocks, nil, win.Start, win.End)
		mm.ServeExactTest(openTest, openMocks)
		if ks == nil {
			ks = dynamicval.NewKnownSet()
		}
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
		return mm
	}

	// 1. ordtwice-: one app-made order number written twice in T1 (and another twice in T2).
	for _, marked := range []bool{false, true} {
		label := "ordtwice_unmarked"
		if marked {
			label = "ordtwice_marked"
		}
		t.Run(label, func(t *testing.T) {
			const sqlText = "INSERT INTO order_events (order_no, step) VALUES (?, ?)"
			mk := func(name, ordNo, step string, okID uint64, at time.Time, sortOrd int64) *models.Mock {
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: ordNo},
					{Type: uint16(mysql.FieldTypeVarString), Value: step},
				}, at, sortOrd)
				m.Spec.MySQLResponses[0].Message.(*mysql.OKPacket).LastInsertID = okID
				m.Spec.Metadata["database"] = "shop"
				m.Spec.Metadata["connID"] = "c1"
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if marked {
					m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
				}
				return m
			}
			t1 := []*models.Mock{
				mk("t1-1", "ORD-20261230-0001", "created", 101, windows[0].Start.Add(time.Second), 1),
				mk("t1-2", "ORD-20261230-0001", "confirmed", 102, windows[0].Start.Add(2*time.Second), 2),
			}
			t2 := []*models.Mock{
				mk("t2-1", "ORD-20261230-0002", "created", 201, windows[1].Start.Add(time.Second), 3),
				mk("t2-2", "ORD-20261230-0002", "confirmed", 202, windows[1].Start.Add(2*time.Second), 4),
			}
			mm := setupOpenTest(t, append(append([]*models.Mock{}, t1...), t2...), t1, "T1", windows[0], nil)
			for i, step := range []string{"created", "confirmed"} {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: "ORD-20261230-9901"},
					{Type: uint16(mysql.FieldTypeVarString), Value: step},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, mm, dc, strict)
				wantID := uint64(101 + i)
				if err != nil || !ok || resp == nil || resp.Message.(*mysql.OKPacket).LastInsertID != wantID {
					t.Fatalf("step %s: want LastInsertID=%d, got ok=%v resp=%v err=%v miss=%s", step, wantID, ok, resp, err, miss)
				}
			}
		})
	}

	// 2. ordbatchn- (11:23 #1): live N1, N1, N2, N2 on recorded ORD-1, ORD-1, ORD-2, ORD-2
	//    returns exact answers 1, 2, 3, 4 in recorded order (both single-stmt and order+line).
	for _, marked := range []bool{false, true} {
		suffix := "unmarked"
		if marked {
			suffix = "marked"
		}
		t.Run("ordbatchn_single_stmt_recorded_order_"+suffix, func(t *testing.T) {
			const sqlText = "SELECT line_body FROM order_batch WHERE order_no = ? AND tag = ?"
			mkSel := func(name, ordNo, body string, at time.Time, sortOrd int64) *models.Mock {
				m := mkCountedSelectExecMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: ordNo},
					{Type: uint16(mysql.FieldTypeVarString), Value: "line"},
				}, body, at, sortOrd)
				m.Spec.Metadata["database"] = "shop"
				m.Spec.Metadata["connID"] = "c1"
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if marked {
					m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
				}
				return m
			}
			t1 := []*models.Mock{
				mkSel("t1-1", "ORD-20261230-0011", "ans-1", windows[0].Start.Add(1*time.Second), 1),
				mkSel("t1-2", "ORD-20261230-0011", "ans-2", windows[0].Start.Add(2*time.Second), 2),
				mkSel("t1-3", "ORD-20261230-0012", "ans-3", windows[0].Start.Add(3*time.Second), 3),
				mkSel("t1-4", "ORD-20261230-0012", "ans-4", windows[0].Start.Add(4*time.Second), 4),
			}
			t2 := []*models.Mock{
				mkSel("t2-1", "ORD-20261230-0021", "ans-t2", windows[1].Start.Add(1*time.Second), 5),
			}
			mm := setupOpenTest(t, append(append([]*models.Mock{}, t1...), t2...), t1, "T1", windows[0], nil)

			liveCalls := []struct {
				ordNo string
				want  string
			}{
				{"ORD-20261230-8001", "ans-1"},
				{"ORD-20261230-8001", "ans-2"},
				{"ORD-20261230-8002", "ans-3"},
				{"ORD-20261230-8002", "ans-4"},
			}
			for i, lc := range liveCalls {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: lc.ordNo},
					{Type: uint16(mysql.FieldTypeVarString), Value: "line"},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, mm, dc, strict)
				if err != nil || !ok || resp == nil || firstRowString(resp) != lc.want {
					t.Fatalf("call %d (%s): want %q, got ok=%v row=%q err=%v miss=%s", i+1, lc.ordNo, lc.want, ok, firstRowString(resp), err, miss)
				}
			}
		})

		t.Run("ordbatchn_order_then_line_recorded_order_"+suffix, func(t *testing.T) {
			const orderSQL = "INSERT INTO orders_b (order_no, kind) VALUES (?, ?)"
			const lineSQL = "INSERT INTO order_lines_b (order_no, sku) VALUES (?, ?)"
			mkW := func(name, sqlText, ordNo, second string, id uint64, at time.Time, sortOrd int64) *models.Mock {
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: ordNo},
					{Type: uint16(mysql.FieldTypeVarString), Value: second},
				}, at, sortOrd)
				m.Spec.MySQLResponses[0].Message.(*mysql.OKPacket).LastInsertID = id
				m.Spec.Metadata["database"] = "shop"
				m.Spec.Metadata["connID"] = "c1"
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if marked {
					m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
				}
				return m
			}
			t1 := []*models.Mock{
				mkW("t1-o1", orderSQL, "ORD-20261230-0101", "std", 1, windows[0].Start.Add(1*time.Second), 1),
				mkW("t1-l1", lineSQL, "ORD-20261230-0101", "sku-a", 2, windows[0].Start.Add(2*time.Second), 2),
				mkW("t1-o2", orderSQL, "ORD-20261230-0102", "std", 3, windows[0].Start.Add(3*time.Second), 3),
				mkW("t1-l2", lineSQL, "ORD-20261230-0102", "sku-a", 4, windows[0].Start.Add(4*time.Second), 4),
			}
			mm := setupOpenTest(t, t1, t1, "T1", windows[0], nil)

			steps := []struct {
				sqlText string
				ordNo   string
				second  string
				wantID  uint64
			}{
				{orderSQL, "ORD-20261230-7001", "std", 1},
				{lineSQL, "ORD-20261230-7001", "sku-a", 2},
				{orderSQL, "ORD-20261230-7002", "std", 3},
				{lineSQL, "ORD-20261230-7002", "sku-a", 4},
			}
			for i, st := range steps {
				req, dc := mkMySQLExecLive(uint32(i+1), st.sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: st.ordNo},
					{Type: uint16(mysql.FieldTypeVarString), Value: st.second},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, mm, dc, strict)
				if err != nil || !ok || resp == nil || resp.Message.(*mysql.OKPacket).LastInsertID != st.wantID {
					t.Fatalf("step %d: want id=%d, got ok=%v resp=%v err=%v miss=%s", i+1, st.wantID, ok, resp, err, miss)
				}
			}
		})
	}

	// 3. custreq- (Step 1 origin): customer from inbound URL (1 recording per customer) -> unrecorded C refused.
	for _, marked := range []bool{false, true} {
		label := "custreq_inbound_url_unmarked"
		if marked {
			label = "custreq_inbound_url_marked"
		}
		t.Run(label, func(t *testing.T) {
			const sqlText = "SELECT name FROM customers_req WHERE cust_code = ? AND scope = ?"
			mkSel := func(name, cust, body string, at time.Time, sortOrd int64) *models.Mock {
				m := mkCountedSelectExecMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: cust},
					{Type: uint16(mysql.FieldTypeVarString), Value: "profile"},
				}, body, at, sortOrd)
				m.Spec.Metadata["database"] = "shop"
				m.Spec.Metadata["connID"] = "c1"
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if marked {
					m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
				}
				return m
			}
			t1 := []*models.Mock{
				mkSel("t1-a", "cust-24567", "row-a", windows[0].Start.Add(time.Second), 1),
			}
			ks := dynamicval.NewKnownSet()
			ks.AddInboundValue("cust-24567")
			ks.AddInboundPair("cust-24567", "cust-24567")
			mm := setupOpenTest(t, t1, t1, "T1", windows[0], ks)

			reqC, dcC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: "cust-66666"},
				{Type: uint16(mysql.FieldTypeVarString), Value: "profile"},
			})
			dcC.Database = "shop"
			if resp, ok, _, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), reqC, mm, dcC, strict); err != nil || ok || resp != nil {
				t.Fatalf("custreq unrecorded cust-66666 must REFUSE, got ok=%v row=%q err=%v", ok, firstRowString(resp), err)
			}
		})
	}

	// 4. INBOX 11:02 #4: THREE customer forms (cust-a/b/c, cust-24567, cust-20261230-00017)
	//    App-held A, A, B in T2 with A in earlier T1 -> live C refused (marked AND unmarked).
	for _, form := range []struct {
		name string
		a    string
		b    string
		c    string
	}{
		{"cust_abc", "cust-a", "cust-b", "cust-c"},
		{"cust_digits", "cust-24567", "cust-88888", "cust-66666"},
		{"cust_date_seq", "cust-20261230-00017", "cust-20261230-00018", "cust-20261230-00019"},
	} {
		for _, marked := range []bool{false, true} {
			suffix := "unmarked"
			if marked {
				suffix = "marked"
			}
			t.Run("three_forms_"+form.name+"_"+suffix, func(t *testing.T) {
				const sqlText = "SELECT tier FROM cust_forms_r39 WHERE cust_id = ? AND kind = ?"
				mkSel := func(name, cust, kind, body string, at time.Time, sortOrd int64) *models.Mock {
					m := mkCountedSelectExecMock(name, sqlText, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: cust},
						{Type: uint16(mysql.FieldTypeVarString), Value: kind},
					}, body, at, sortOrd)
					m.Spec.Metadata["database"] = "shop"
					m.Spec.Metadata["connID"] = "c1"
					m.TestModeInfo.Lifetime = models.LifetimePerTest
					m.TestModeInfo.IsFiltered = true
					if marked {
						m.Spec.ReqBodyNoise = map[string][]string{"parameters.0.value": {}}
					}
					return m
				}
				t1 := []*models.Mock{
					mkSel("t1-a", form.a, "ord-0", "row-t1-a", windows[0].Start.Add(time.Second), 1),
				}
				t2 := []*models.Mock{
					mkSel("t2-a1", form.a, "ord-1", "row-t2-a1", windows[1].Start.Add(1*time.Second), 2),
					mkSel("t2-a2", form.a, "ord-2", "row-t2-a2", windows[1].Start.Add(2*time.Second), 3),
					mkSel("t2-b1", form.b, "ord-3", "row-t2-b1", windows[1].Start.Add(3*time.Second), 4),
				}
				mm := setupOpenTest(t, append(append([]*models.Mock{}, t1...), t2...), t2, "T2", windows[1], nil)

				reqC, dcC := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: form.c},
					{Type: uint16(mysql.FieldTypeVarString), Value: "ord-1"},
				})
				dcC.Database = "shop"
				if resp, ok, _, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), reqC, mm, dcC, strict); err != nil || ok || resp != nil {
					t.Fatalf("%s (%s): live C=%q must REFUSE, got ok=%v row=%q err=%v", form.name, suffix, form.c, ok, firstRowString(resp), err)
				}
			})
		}
	}

	// 5. INBOX 11:04 #3 ownsess-: T1 1 write S1, T2 2 writes S2 -> live new UUID/ULID/hex served.
	for _, marked := range []bool{false, true} {
		suffix := "unmarked"
		if marked {
			suffix = "marked"
		}
		t.Run("ownsess_new_uuid_served_"+suffix, func(t *testing.T) {
			const sqlText = "INSERT INTO sessions_own (sess_key, session_id) VALUES (?, ?)"
			mkW := func(name, sk, sid string, at time.Time, sortOrd int64) *models.Mock {
				m := mkBareOKExecWriteMock(name, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: sk},
					{Type: uint16(mysql.FieldTypeVarString), Value: sid},
				}, at, sortOrd)
				m.Spec.Metadata["database"] = "shop"
				m.Spec.Metadata["connID"] = "c1"
				m.TestModeInfo.Lifetime = models.LifetimePerTest
				m.TestModeInfo.IsFiltered = true
				if marked {
					m.Spec.ReqBodyNoise = map[string][]string{"parameters.1.value": {}}
				}
				return m
			}
			s1 := "7c9e6679-7425-40de-944b-e07fc1f90ae7"
			s2 := "a81bc81b-dead-4e5d-abff-90865d1e13b1"
			sNew := "3f2504e0-4f89-41d3-9a0c-0305e82c3301"
			t1 := []*models.Mock{mkW("t1-s1", "session::1001", s1, windows[0].Start.Add(time.Second), 1)}
			t2 := []*models.Mock{
				mkW("t2-s2a", "session::1002", s2, windows[1].Start.Add(1*time.Second), 2),
				mkW("t2-s2b", "session::1002", s2, windows[1].Start.Add(2*time.Second), 3),
			}
			mm := setupOpenTest(t, append(append([]*models.Mock{}, t1...), t2...), t2, "T2", windows[1], nil)
			for i := 0; i < 2; i++ {
				req, dc := mkMySQLExecLive(1, sqlText, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: "session::1002"},
					{Type: uint16(mysql.FieldTypeVarString), Value: sNew},
				})
				dc.Database = "shop"
				resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), req, mm, dc, strict)
				if err != nil || !ok || resp == nil {
					t.Fatalf("ownsess call %d (%s): want served, got ok=%v resp=%v err=%v miss=%s", i+1, suffix, ok, resp, err, miss)
				}
			}
		})
	}
}
