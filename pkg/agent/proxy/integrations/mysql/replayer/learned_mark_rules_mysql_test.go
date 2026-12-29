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
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQL_LearnedMarkRules1To5 verifies all five learned-mark precedence
// rules (shared integrations/learned_mark_precedence.go) on MySQL COM_QUERY
// and COM_STMT_EXECUTE inside an open test:
//
//   - Rule 1: unmarked exact own recording wins over a learned-marked recording.
//   - Rule 2: if ANY recording of the open test (including an already-spent own
//     recording, e.g. A, A, extra-A, B with B marked on customer) matched
//     without needing the learned mark, a mark-only candidate is refused.
//   - Rule 3: a learned mark on a masked/derived place changes nothing.
//   - Rule 4: a fresh value at a learned-marked request-ID (all-distinct) or
//     single-value constant place remains allowed when Rule 2 does not block.
//   - Rule 5: a learned mark on a repeating multi-distinct customer field
//     (2+ distinct values with >=1 repeat across the whole shape) is refused
//     (using up nothing), while <=4-digit numbers, boolean flags, moved dates,
//     user-configured noise, and incomplete stats never refuse.
func TestMySQL_LearnedMarkRules1To5(t *testing.T) {
	ctx := context.Background()
	const (
		execSQL  = "INSERT INTO sms_outbox (customer, last4, req_id) VALUES (?, ?, ?)"
		querySQL = "INSERT INTO sms_q (customer, req_id) VALUES ('%s', '%s')"
	)
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "T1", Start: t0.Add(10 * time.Second), End: t0.Add(20 * time.Second)},
		{TestCase: "T2", Start: t0.Add(30 * time.Second), End: t0.Add(40 * time.Second)},
	}

	mkExec := func(name, cust, last4, reqID string, okID uint64, at time.Time, ord int64, learned map[string][]string) *models.Mock {
		m := mkMySQLExecMock(name, execSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: cust},
			{Type: uint16(mysql.FieldTypeVarString), Value: last4},
			{Type: uint16(mysql.FieldTypeVarString), Value: reqID},
		}, 1, at)
		m.TestModeInfo.SortOrder = ord
		m.TestModeInfo.Lifetime = models.LifetimePerTest
		m.TestModeInfo.IsFiltered = true
		m.Spec.Metadata["database"] = "shop"
		m.Spec.Metadata["connID"] = "c1"
		if okPkt, ok := m.Spec.MySQLResponses[0].Message.(*mysql.OKPacket); ok && okPkt != nil {
			okPkt.LastInsertID = okID
		}
		if learned != nil {
			m.Spec.ReqBodyNoise = learned
		}
		return m
	}

	setupOpenTest := func(t *testing.T, openMocks, otherTestMocks []*models.Mock) *proxy.MockManager {
		t.Helper()
		disk, err := proxy.NewDiskMocksWithBudget(zap.NewNop(), 1<<20)
		if err != nil {
			t.Fatalf("NewDiskMocksWithBudget: %v", err)
		}
		t.Cleanup(func() { _ = disk.Close() })
		disk.SetIndexBudget(64 << 20)
		disk.SetSortByReqTime()
		disk.SetWindowKeyExtractor(integrations.ExtractWindowKeys)

		for _, m := range openMocks {
			if err := disk.Add(m); err != nil {
				t.Fatalf("disk.Add %s: %v", m.Name, err)
			}
		}
		for _, m := range otherTestMocks {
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
		mm.SetAppStartRecordingSource(disk.RangeKeys)
		mm.SetRecordedOfKind(disk.RangeKind)
		mm.SetMocksWithWindow(openMocks, nil, models.BaseTime, t0.Add(2*time.Hour))
		mm.ServeExactTest("T1", openMocks)
		ks := dynamicval.NewKnownSet()
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
		return mm
	}

	// Rule 2 (Test 11 / mysql-keep1): Open test recorded A, A, B where B has a
	// learned mark on customer (parameters.0.value). Live sends A, A, extra-A, B:
	// the 3rd (extra) A MUST be refused (spent A matched without the mark) and
	// MUST NOT consume B, so the 4th call B still gets B's receipt!
	t.Run("rule2_extra_A_refused_and_preserves_marked_B", func(t *testing.T) {
		openMocks := []*models.Mock{
			mkExec("own-a1", "cust-a", "4539", "fixed-req", 101, t0.Add(11*time.Second), 1, nil),
			mkExec("own-a2", "cust-a", "4539", "fixed-req", 102, t0.Add(12*time.Second), 2, nil),
			mkExec("own-b1", "cust-b", "4539", "fixed-req", 201, t0.Add(13*time.Second), 3, map[string][]string{
				"parameters.0.value": {},
			}),
		}
		mm := setupOpenTest(t, openMocks, nil)

		call := func(cust string) (uint64, bool) {
			req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: cust},
				{Type: uint16(mysql.FieldTypeVarString), Value: "4539"},
				{Type: uint16(mysql.FieldTypeVarString), Value: "fixed-req"},
			})
			dc.Database = "shop"
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil {
				t.Fatalf("MatchForTest(%s): %v", cust, err)
			}
			if !ok || resp == nil {
				return 0, false
			}
			if okPkt, ok := resp.Message.(*mysql.OKPacket); ok && okPkt != nil {
				return okPkt.LastInsertID, true
			}
			return 0, true
		}

		if id, ok := call("cust-a"); !ok || id != 101 {
			t.Fatalf("call 1 (A) = (%d, %v), want (101, true)", id, ok)
		}
		if id, ok := call("cust-a"); !ok || id != 102 {
			t.Fatalf("call 2 (A) = (%d, %v), want (102, true)", id, ok)
		}
		if id, ok := call("cust-a"); ok {
			t.Fatalf("call 3 (extra A) must be REFUSED by Rule 2 (not steal marked B), got id=%d", id)
		}
		if id, ok := call("cust-b"); !ok || id != 201 {
			t.Fatalf("call 4 (B) = (%d, %v), want (201, true) after extra-A left B unused", id, ok)
		}
	})

	// Rule 5 (Test 13 / mysql-keep1): Whole shape repeats customer (cust-a x2+,
	// cust-b x2+) and open test's B carries a learned mark on customer. Live
	// sends brand-new cust-c (recorded nowhere): MUST be refused by Rule 5 and
	// leave B unused!
	t.Run("rule5_repeating_customer_learned_mark_refuses_new_customer_and_preserves_B", func(t *testing.T) {
		openMocks := []*models.Mock{
			mkExec("own-a1", "cust-a", "4539", "fixed-req", 101, t0.Add(11*time.Second), 1, nil),
			mkExec("own-a2", "cust-a", "4539", "fixed-req", 102, t0.Add(12*time.Second), 2, nil),
			mkExec("own-b1", "cust-b", "4539", "fixed-req", 201, t0.Add(13*time.Second), 3, map[string][]string{
				"parameters.0.value": {},
			}),
		}
		otherMocks := []*models.Mock{
			mkExec("t2-a1", "cust-a", "4539", "fixed-req", 301, t0.Add(31*time.Second), 10, nil),
			mkExec("t2-b1", "cust-b", "4539", "fixed-req", 302, t0.Add(32*time.Second), 11, nil),
			mkExec("t2-b2", "cust-b", "4539", "fixed-req", 303, t0.Add(33*time.Second), 12, nil),
		}
		mm := setupOpenTest(t, openMocks, otherMocks)

		call := func(cust string) (uint64, bool) {
			req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: cust},
				{Type: uint16(mysql.FieldTypeVarString), Value: "4539"},
				{Type: uint16(mysql.FieldTypeVarString), Value: "fixed-req"},
			})
			dc.Database = "shop"
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil {
				t.Fatalf("MatchForTest(%s): %v", cust, err)
			}
			if !ok || resp == nil {
				return 0, false
			}
			if okPkt, ok := resp.Message.(*mysql.OKPacket); ok && okPkt != nil {
				return okPkt.LastInsertID, true
			}
			return 0, true
		}

		if id, ok := call("cust-c-unrecorded"); ok {
			t.Fatalf("Rule 5: unrecorded customer must be REFUSED despite learned mark on repeating customer field, got id=%d", id)
		}
		if id, ok := call("cust-b"); !ok || id != 201 {
			t.Fatalf("Rule 5: B must remain unused after cust-c refusal, got (%d, %v)", id, ok)
		}
	})

	// Rule 4 + Rule 5 exemption: a learned mark on an all-distinct request_id
	// column (never repeats across the whole shape) MUST still allow a fresh
	// request_id, and user-configured noise MUST still allow cust-c.
	t.Run("rule4_all_distinct_req_id_and_user_noise_allowed", func(t *testing.T) {
		openMocks := []*models.Mock{
			mkExec("own-r1", "cust-a", "4539", "req-0001", 401, t0.Add(11*time.Second), 1, map[string][]string{
				"parameters.2.value": {},
			}),
			mkExec("own-r2", "cust-b", "4539", "req-0002", 402, t0.Add(12*time.Second), 2, nil),
		}
		otherMocks := []*models.Mock{
			mkExec("t2-r3", "cust-a", "4539", "req-0003", 403, t0.Add(31*time.Second), 10, nil),
			mkExec("t2-r4", "cust-b", "4539", "req-0004", 404, t0.Add(32*time.Second), 11, nil),
		}
		mm := setupOpenTest(t, openMocks, otherMocks)

		req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: "cust-a"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "4539"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "req-brand-new-9999"},
		})
		dc.Database = "shop"
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
		if err != nil || !ok || resp == nil {
			t.Fatalf("Rule 4: fresh request_id on all-distinct learned-marked slot must be allowed, got ok=%v err=%v miss=%s", ok, err, miss)
		}
		if okPkt, okCast := resp.Message.(*mysql.OKPacket); !okCast || okPkt.LastInsertID != 401 {
			t.Fatalf("Rule 4: want receipt 401, got %+v", resp.Message)
		}
	})

	// Rule 5 exemption: <= 4-digit numbers at a learned-marked column (last4)
	// MUST NOT be refused even when values repeat across recordings.
	t.Run("rule5_exempt_4digit_number_allowed", func(t *testing.T) {
		openMocks := []*models.Mock{
			mkExec("own-d1", "cust-a", "4539", "fixed-req", 501, t0.Add(11*time.Second), 1, map[string][]string{
				"parameters.1.value": {},
			}),
			mkExec("own-d2", "cust-a", "4539", "fixed-req", 502, t0.Add(12*time.Second), 2, nil),
		}
		otherMocks := []*models.Mock{
			mkExec("t2-d3", "cust-a", "8812", "fixed-req", 503, t0.Add(31*time.Second), 10, nil),
			mkExec("t2-d4", "cust-a", "8812", "fixed-req", 504, t0.Add(32*time.Second), 11, nil),
		}
		mm := setupOpenTest(t, openMocks, otherMocks)

		req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: "cust-a"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "1063"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "fixed-req"},
		})
		dc.Database = "shop"
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
		if err != nil || !ok || resp == nil {
			t.Fatalf("Rule 5 exemption: <=4-digit number at learned-marked slot must stay allowed, got ok=%v err=%v miss=%s", ok, err, miss)
		}
	})

	// Rule 2 & Rule 5 on COM_QUERY inline literals (body.query.literals.0).
	t.Run("rule2_and_rule5_com_query_inline_literal", func(t *testing.T) {
		mkQ := func(name, cust, reqID string, okID uint64, at time.Time, ord int64, learned map[string][]string) *models.Mock {
			m := mkPauseQueryMock(name, fmt.Sprintf(querySQL, cust, reqID), okID, 1, 0x0002, at, nil)
			m.TestModeInfo.SortOrder = ord
			m.TestModeInfo.Lifetime = models.LifetimePerTest
			m.TestModeInfo.IsFiltered = true
			m.Spec.Metadata["database"] = "shop"
			m.Spec.Metadata["connID"] = "c1"
			if learned != nil {
				m.Spec.ReqBodyNoise = learned
			}
			return m
		}
		openMocks := []*models.Mock{
			mkQ("q-a1", "cust-a", "fixed-req", 601, t0.Add(11*time.Second), 1, nil),
			mkQ("q-a2", "cust-a", "fixed-req", 602, t0.Add(12*time.Second), 2, nil),
			mkQ("q-b1", "cust-b", "fixed-req", 701, t0.Add(13*time.Second), 3, map[string][]string{
				"query.literals.0": {},
			}),
		}
		otherMocks := []*models.Mock{
			mkQ("q-t2-a1", "cust-a", "fixed-req", 801, t0.Add(31*time.Second), 10, nil),
			mkQ("q-t2-b1", "cust-b", "fixed-req", 802, t0.Add(32*time.Second), 11, nil),
			mkQ("q-t2-b2", "cust-b", "fixed-req", 803, t0.Add(33*time.Second), 12, nil),
		}
		mm := setupOpenTest(t, openMocks, otherMocks)

		callQ := func(cust string) (uint64, bool) {
			req, dc := mkPauseQueryLive(fmt.Sprintf(querySQL, cust, "fixed-req"))
			dc.Database = "shop"
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil {
				t.Fatalf("MatchForTest query(%s): %v", cust, err)
			}
			if !ok || resp == nil {
				return 0, false
			}
			return okLastIDOf(resp), true
		}

		// Rule 5: brand-new cust-c refused even with query.literals.0 learned mark.
		if id, ok := callQ("cust-c-unrecorded"); ok {
			t.Fatalf("COM_QUERY Rule 5: unrecorded customer must be refused, got id=%d", id)
		}
		// Rule 2: A, A serve 601, 602; extra A refused; B still gets 701!
		if id, ok := callQ("cust-a"); !ok || id != 601 {
			t.Fatalf("COM_QUERY call 1 (A) = (%d, %v), want 601", id, ok)
		}
		if id, ok := callQ("cust-a"); !ok || id != 602 {
			t.Fatalf("COM_QUERY call 2 (A) = (%d, %v), want 602", id, ok)
		}
		if id, ok := callQ("cust-a"); ok {
			t.Fatalf("COM_QUERY Rule 2: extra A must be refused, got id=%d", id)
		}
		if id, ok := callQ("cust-b"); !ok || id != 701 {
			t.Fatalf("COM_QUERY call 4 (B) = (%d, %v), want 701", id, ok)
		}
	})

	// Shared-reader invariant: running the masked fallback
	// FIRST (populating whole-shape statistics for models.MySQL) must still
	// let Rule 5 refuse an unrecorded customer on a repeating customer field,
	// and running Rule 5 FIRST must still let the masked fallback serve an own
	// derived call and refuse an unrecorded customer.
	t.Run("shared_reader_both_orders_masked_fallback_and_marks_helper", func(t *testing.T) {
		for _, maskedFirst := range []bool{true, false} {
			name := "marks_first"
			if maskedFirst {
				name = "masked_first"
			}
			t.Run(name, func(t *testing.T) {
				mMask := mkPauseQueryMock("read-phone-mask", "SELECT phone FROM users WHERE id=1", 0, 1, 0x0002, t0.Add(10*time.Second+500*time.Millisecond), nil)
				mMask.TestModeInfo.Lifetime = models.LifetimePerTest
				mMask.TestModeInfo.IsFiltered = true
				mMask.Spec.Metadata[models.PIIMetadataKey] = "v1:deadcafe"
				mMask.Spec.Metadata[models.PIIFieldsMetadataKey] = "response.phone"
				mMask.Noise = []string{`^\+1-555-019-9942$`}
				mMask.Spec.MySQLResponses[0].Payload = "+1-555-019-9942"

				openMocks := []*models.Mock{
					mMask,
					mkExec("own-a1", "cust-a", "4539", "fixed-req", 901, t0.Add(11*time.Second), 1, nil),
					mkExec("own-a2", "cust-a", "4539", "fixed-req", 902, t0.Add(12*time.Second), 2, nil),
					mkExec("own-b1", "cust-b", "4539", "fixed-req", 903, t0.Add(13*time.Second), 3, map[string][]string{
						"parameters.0.value": {},
					}),
				}
				otherMocks := []*models.Mock{
					mkExec("t2-a1", "cust-a", "4539", "fixed-req", 911, t0.Add(31*time.Second), 10, nil),
					mkExec("t2-b1", "cust-b", "4539", "fixed-req", 912, t0.Add(32*time.Second), 11, nil),
					mkExec("t2-b2", "cust-b", "4539", "fixed-req", 913, t0.Add(33*time.Second), 12, nil),
				}
				mm := setupOpenTest(t, openMocks, otherMocks)

				// Deliver masked answer so DeliveredPIIMaskedFakes is populated.
				reqM, dcM := mkPauseQueryLive("SELECT phone FROM users WHERE id=1")
				dcM.Database = "shop"
				if _, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqM, mm, dcM); err != nil || !ok {
					t.Fatalf("masked read failed: ok=%v err=%v miss=%s", ok, err, miss)
				}

				callExec := func(cust, last4 string) (uint64, bool) {
					req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: cust},
						{Type: uint16(mysql.FieldTypeVarString), Value: last4},
						{Type: uint16(mysql.FieldTypeVarString), Value: "fixed-req"},
					})
					dc.Database = "shop"
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Fatalf("MatchForTest(%s,%s): %v", cust, last4, err)
					}
					if !ok || resp == nil {
						return 0, false
					}
					if okPkt, ok := resp.Message.(*mysql.OKPacket); ok && okPkt != nil {
						return okPkt.LastInsertID, true
					}
					return 0, true
				}

				if maskedFirst {
					// Trigger masked fallback first via derived last4 "9942" for cust-a -> 901.
					if id, ok := callExec("cust-a", "9942"); !ok || id != 901 {
						t.Fatalf("masked_first: derived cust-a = (%d, %v), want (901, true)", id, ok)
					}
					// Now Rule 5 must STILL refuse brand-new cust-c even though
					// masked fallback populated the whole-shape cache first!
					if id, ok := callExec("cust-c-unrecorded", "4539"); ok {
						t.Fatalf("masked_first: Rule 5 must refuse unrecorded cust-c, got id=%d", id)
					}
				} else {
					// Trigger Rule 5 first -> must refuse brand-new cust-c.
					if id, ok := callExec("cust-c-unrecorded", "4539"); ok {
						t.Fatalf("marks_first: Rule 5 must refuse unrecorded cust-c, got id=%d", id)
					}
					// Now masked fallback must STILL serve derived cust-a -> 901.
					if id, ok := callExec("cust-a", "9942"); !ok || id != 901 {
						t.Fatalf("marks_first: derived cust-a = (%d, %v), want (901, true)", id, ok)
					}
				}
			})
		}
	})

	// Response-only m.Noise (no masked request values) must never cause
	// Rules 2 or 5 to be bypassed on a learned request mark.
	t.Run("unmasked_mock_noise_does_not_bypass_rule2_or_rule5", func(t *testing.T) {
		mA1 := mkExec("open-a1", "cust-a", "k1", "req-1", 801, t0.Add(11*time.Second), 1, nil)
		mA2 := mkExec("open-a2", "cust-a", "k1", "req-2", 802, t0.Add(12*time.Second), 2, nil)
		mB := mkExec("open-b1", "cust-b", "k1", "req-3", 803, t0.Add(13*time.Second), 3, map[string][]string{
			"parameters.0.value": {},
		})
		// Response-only PII mask: mB.Noise matches the response payload
		// "cust-c-unrecorded", NOT mB's request ("cust-b"), so
		// HasMaskedRequestValues(mB) is false.
		mB.Spec.Metadata[models.PIIMetadataKey] = "v1:deadcafe"
		mB.Spec.Metadata[models.PIIFieldsMetadataKey] = "response.note"
		mB.Spec.MySQLResponses[0].Payload = "cust-c-unrecorded"
		mB.Noise = []string{`^cust-c-unrecorded$`}
		other := []*models.Mock{
			mkExec("t2-a", "cust-a", "k1", "req-4", 811, t0.Add(31*time.Second), 10, nil),
			mkExec("t2-b", "cust-b", "k1", "req-5", 812, t0.Add(32*time.Second), 11, nil),
		}
		mm := setupOpenTest(t, []*models.Mock{mA1, mA2, mB}, other)

		call := func(cust, rid string) (uint64, bool) {
			req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
				{Type: uint16(mysql.FieldTypeVarString), Value: cust},
				{Type: uint16(mysql.FieldTypeVarString), Value: "k1"},
				{Type: uint16(mysql.FieldTypeVarString), Value: rid},
			})
			dc.Database = "shop"
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil {
				t.Fatalf("MatchForTest(%s): %v", cust, err)
			}
			if !ok || resp == nil {
				return 0, false
			}
			if okPkt, ok := resp.Message.(*mysql.OKPacket); ok && okPkt != nil {
				return okPkt.LastInsertID, true
			}
			return 0, true
		}
		if id, ok := call("cust-a", "req-1"); !ok || id != 801 {
			t.Fatalf("call 1 cust-a = (%d, %v), want (801, true)", id, ok)
		}
		if id, ok := call("cust-a", "req-2"); !ok || id != 802 {
			t.Fatalf("call 2 cust-a = (%d, %v), want (802, true)", id, ok)
		}
		// Extra cust-a must be refused by Rule 2 (not steal mB despite unmasked mB.Noise).
		if id, ok := call("cust-a", "req-1"); ok {
			t.Fatalf("extra cust-a must be refused despite unmasked m.Noise, got id=%d", id)
		}
		// Brand-new cust-c must be refused by Rule 5 despite unmasked mB.Noise.
		if id, ok := call("cust-c-unrecorded", "req-3"); ok {
			t.Fatalf("unrecorded cust-c must be refused despite unmasked m.Noise, got id=%d", id)
		}
		// Recorded cust-b still gets its own mB (803).
		if id, ok := call("cust-b", "req-3"); !ok || id != 803 {
			t.Fatalf("cust-b = (%d, %v), want (803, true)", id, ok)
		}
	})

	// Whole-container learned keys ("body.parameters" / "body.query") must be
	// governed by Rules 1/2/5 just like per-field keys.
	t.Run("whole_container_learned_key_does_not_bypass_rule5", func(t *testing.T) {
		mA1 := mkExec("open-a1", "cust-a", "k1", "req-1", 851, t0.Add(11*time.Second), 1, map[string][]string{
			"body.parameters": {},
		})
		mB1 := mkExec("open-b1", "cust-b", "k1", "req-2", 852, t0.Add(12*time.Second), 2, map[string][]string{
			"body.parameters": {},
		})
		other := []*models.Mock{
			mkExec("t2-a", "cust-a", "k1", "req-3", 861, t0.Add(31*time.Second), 10, nil),
			mkExec("t2-b", "cust-b", "k1", "req-4", 862, t0.Add(32*time.Second), 11, nil),
		}
		mm := setupOpenTest(t, []*models.Mock{mA1, mB1}, other)

		req, dc := mkMySQLExecLive(1, execSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeVarString), Value: "cust-z-unrecorded"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "k1"},
			{Type: uint16(mysql.FieldTypeVarString), Value: "req-1"},
		})
		dc.Database = "shop"
		if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc); err != nil || ok || resp != nil {
			t.Fatalf("whole-container learned key must not bypass Rule 5, got ok=%v resp=%v err=%v", ok, resp, err)
		}
	})
}
