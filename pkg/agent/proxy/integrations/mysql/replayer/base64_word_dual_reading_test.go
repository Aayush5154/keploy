package replayer_test

import (
	"context"
	"encoding/base64"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQLBase64WordDualReading verifies that plain ASCII words which happen
// to be canonical standard base64 of printable non-ASCII UTF-8 bytes ("zado",
// "zape", "1KI6", "Idea", "Isabella") are not judged only in their decoded
// form, which previously allowed unmarked drift ("zado" -> "shipped") to be
// answered without any mark.
//
// Enforced dual-reading rule across all MySQL wire-string paths:
//   - a. Equal in either reading (raw or decoded) => equal, served.
//   - b. Not equal => refused as soon as ONE reading says different; decoded on
//     only one side => different.
func TestMySQLBase64WordDualReading(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 30, 7, 43, 17, 0, time.UTC)
	winStart := base.Add(-time.Minute)
	winEnd := base.Add(10 * time.Minute)

	encWire := func(s string) string {
		for i := 0; i < len(s); i++ {
			if s[i] >= 0x80 {
				return base64.StdEncoding.EncodeToString([]byte(s))
			}
		}
		return s
	}

	const smsSQL = "INSERT INTO sms (customer, channel, region) VALUES (?, ?, ?)"

	mkSMSMock := func(name, cust, chanVal, region string, lastID uint64, at time.Time) *models.Mock {
		m := mkTestMySQLExecMock(t, name, smsSQL, []mysql.Parameter{
			{Type: 0xfe, Value: cust},
			{Type: 0xfe, Value: chanVal},
			{Type: 0xfe, Value: region},
		}, "", at, nil)
		m.Spec.Metadata["database"] = "shop"
		m.Spec.Metadata["connID"] = "2"
		m.Spec.MySQLResponses = []mysql.Response{{
			PacketBundle: mysql.PacketBundle{
				Header:  &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 9, SequenceID: 1}, Type: "OK"},
				Message: &mysql.OKPacket{Header: mysql.OK, AffectedRows: 1, LastInsertID: lastID, StatusFlags: 2},
			},
		}}
		return m
	}

	smsDCtx := func() *wire.DecodeContext {
		return &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{7: smsSQL},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{7: {StatementID: 7, NumParams: 3}},
		}
	}

	// Cut-down multi-recording scenario (mock-36 with "zado" plus sibling
	// recordings mock-6 "bomo" and mock-21 "mipa"), replayed with NO marks
	// when live sends region="shipped".
	refuseWordCases := []struct {
		name     string
		recWord  string
		liveWord string
	}{
		{"zado_to_shipped", "zado", "shipped"},
		{"zape_to_shipped", "zape", "shipped"},
		{"gimi_to_shipped", "gimi", "shipped"},
		{"1KI6_to_shipped", "1KI6", "shipped"},
		{"shipped_to_zado", "shipped", "zado"},
		{"zado_to_zape_both_b64_words", "zado", "zape"},
		{"Idea_to_shipped", "Idea", "shipped"},
		{"Isabella_to_shipped", "Isabella", "shipped"},
	}

	for _, tc := range refuseWordCases {
		t.Run("refuse_sms_"+tc.name, func(t *testing.T) {
			m6 := mkSMSMock("mock-6", "session::1001", "card", "bomo", 5001, base.Add(time.Second))
			m21 := mkSMSMock("mock-21", "session::1003", "card", "mipa", 5004, base.Add(2*time.Second))
			m36 := mkSMSMock("mock-36", "session::1005", "card", tc.recWord, 5007, base.Add(3*time.Second))
			all := []*models.Mock{m6, m21, m36}
			mm := makeExactTestMySQLManager(t, "get-t-by-id-5", []*models.Mock{m36}, nil, all, winStart, winEnd, base.Add(time.Minute))

			liveReq := liveExecReq(7, []mysql.Parameter{
				{Type: 0xfe, Value: "session::1005"},
				{Type: 0xfe, Value: "card"},
				{Type: 0xfe, Value: tc.liveWord},
			})
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), liveReq, mm, smsDCtx())
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if ok {
				var lid uint64
				if resp != nil {
					if okp, isOK := resp.Message.(*mysql.OKPacket); isOK && okp != nil {
						lid = okp.LastInsertID
					}
				}
				t.Fatalf("%s (%q -> %q): MUST be REFUSED without any mark, got SERVED last_insert_id=%d", tc.name, tc.recWord, tc.liveWord, lid)
			}
		})
	}

	// Same refusal when the plain word is inline in COM_QUERY (no prepared params).
	t.Run("refuse_com_query_zado_to_shipped", func(t *testing.T) {
		recQ := "INSERT INTO sms (customer, channel, region) VALUES ('session::1005', 'card', 'zado')"
		liveQ := "INSERT INTO sms (customer, channel, region) VALUES ('session::1005', 'card', 'shipped')"
		m := mkTestMySQLQueryMock(t, "mq-zado", recQ, "ok-5007", base.Add(time.Second), nil, nil)
		m.Spec.Metadata["database"] = "shop"
		mm := makeExactTestMySQLManager(t, "tc-q-zado", []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
		resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), liveQueryReq(liveQ), mm, &wire.DecodeContext{Database: "shop"})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if ok {
			t.Fatalf("COM_QUERY zado -> shipped MUST be REFUSED, got SERVED (%q)", okInfo(resp))
		}
	})

	// Rule (a): real recorded UTF-8 name equal (both base64, and base64 vs raw UTF-8) MUST serve.
	utf8EqualCases := []struct {
		name string
		rec  string
		live string
	}{
		{"wire_b64_equal", encWire("M\u00fcnchen"), encWire("M\u00fcnchen")},
		{"wire_b64_vs_utf8_text", encWire("M\u00fcnchen"), "M\u00fcnchen"},
		{"utf8_text_vs_wire_b64", "M\u00fcnchen", encWire("M\u00fcnchen")},
		{"raw_word_equal_zado", "zado", "zado"},
	}
	for _, tc := range utf8EqualCases {
		t.Run("serve_utf8_equal_"+tc.name, func(t *testing.T) {
			const sql = "SELECT id FROM customers WHERE city = ?"
			m := mkTestMySQLExecMock(t, "m-eq-"+tc.name, sql, []mysql.Parameter{{Type: 0xfe, Value: tc.rec}}, "city-ok", base.Add(time.Second), nil)
			m.Spec.Metadata["database"] = "shop"
			mm := makeExactTestMySQLManager(t, "tc-eq-"+tc.name, []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
			dctx := &wire.DecodeContext{
				Database:           "shop",
				StmtIDToQuery:      map[uint32]string{1: sql},
				PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
			}
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: tc.live}}), mm, dctx)
			if err != nil || !ok || okInfo(resp) != "city-ok" {
				t.Fatalf("%s: want SERVED city-ok, got ok=%v info=%q miss=%s err=%v", tc.name, ok, okInfo(resp), miss, err)
			}
		})
	}

	// Rule (b): recorded UTF-8 name changed MUST be refused in every direction.
	utf8ChangedCases := []struct {
		name string
		rec  string
		live string
	}{
		{"b64_munchen_to_b64_zurich", encWire("M\u00fcnchen"), encWire("Z\u00fcrich")},
		{"b64_munchen_to_ascii_berlin", encWire("M\u00fcnchen"), "Berlin"},
		{"ascii_berlin_to_b64_munchen", "Berlin", encWire("M\u00fcnchen")},
		{"b64_jose_to_ascii_jose", encWire("Jos\u00e9"), "Jose"},
	}
	for _, tc := range utf8ChangedCases {
		t.Run("refuse_utf8_changed_"+tc.name, func(t *testing.T) {
			const sql = "INSERT INTO customers (city) VALUES (?)"
			m := mkTestMySQLExecMock(t, "m-chg-"+tc.name, sql, []mysql.Parameter{{Type: 0xfe, Value: tc.rec}}, "wrong-row", base.Add(time.Second), nil)
			m.Spec.Metadata["database"] = "shop"
			mm := makeExactTestMySQLManager(t, "tc-chg-"+tc.name, []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
			dctx := &wire.DecodeContext{
				Database:           "shop",
				StmtIDToQuery:      map[uint32]string{1: sql},
				PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
			}
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: tc.live}}), mm, dctx)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if ok {
				t.Fatalf("%s: changed UTF-8 name MUST be REFUSED, got SERVED (%q)", tc.name, okInfo(resp))
			}
		})
	}

	// New UUID in BOTH forms (plain text UUID, BINARY(16) base64 UUID, and
	// non-ASCII UTF-8 note carrying a fresh UUID) MUST keep serving.
	t.Run("serve_new_uuid_plain_text", func(t *testing.T) {
		const sql = "INSERT INTO events (event_id) VALUES (?)"
		m := mkTestMySQLExecMock(t, "m-uuid-txt", sql, []mysql.Parameter{{Type: 0xfe, Value: "550e8400-e29b-41d4-a716-446655440001"}}, "uuid-txt-ok", base.Add(time.Second), nil)
		m.Spec.Metadata["database"] = "shop"
		mm := makeExactTestMySQLManager(t, "tc-uuid-txt", []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
		dctx := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: sql},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
		}
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: "7c9e6679-7425-40de-944b-e07fc1f90ae1"}}), mm, dctx)
		if err != nil || !ok || okInfo(resp) != "uuid-txt-ok" {
			t.Fatalf("plain UUID: want SERVED uuid-txt-ok, got ok=%v info=%q miss=%s err=%v", ok, okInfo(resp), miss, err)
		}
	})

	t.Run("serve_new_uuid_binary16_base64", func(t *testing.T) {
		const sql = "INSERT INTO events (event_id) VALUES (?)"
		recUUID := []byte{0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x01}
		liveUUID := []byte{0x7c, 0x9e, 0x66, 0x79, 0x74, 0x25, 0x40, 0xde, 0x94, 0x4b, 0xe0, 0x7f, 0xc1, 0xf9, 0x0a, 0xe1}
		m := mkTestMySQLExecMock(t, "m-uuid-bin", sql, []mysql.Parameter{{Type: 0xfe, Value: base64.StdEncoding.EncodeToString(recUUID)}}, "uuid-bin-ok", base.Add(time.Second), nil)
		m.Spec.Metadata["database"] = "shop"
		mm := makeExactTestMySQLManager(t, "tc-uuid-bin", []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
		dctx := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: sql},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
		}
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: base64.StdEncoding.EncodeToString(liveUUID)}}), mm, dctx)
		if err != nil || !ok || okInfo(resp) != "uuid-bin-ok" {
			t.Fatalf("binary16 UUID: want SERVED uuid-bin-ok, got ok=%v info=%q miss=%s err=%v", ok, okInfo(resp), miss, err)
		}
	})

	t.Run("serve_new_uuid_inside_non_ascii_wire_text", func(t *testing.T) {
		const sql = "INSERT INTO audit (note) VALUES (?)"
		recNote := encWire("Bestellung M\u00fcnchen 550e8400-e29b-41d4-a716-446655440001")
		liveNote := encWire("Bestellung M\u00fcnchen 7c9e6679-7425-40de-944b-e07fc1f90ae1")
		m := mkTestMySQLExecMock(t, "m-uuid-utf8", sql, []mysql.Parameter{{Type: 0xfe, Value: recNote}}, "uuid-utf8-ok", base.Add(time.Second), nil)
		m.Spec.Metadata["database"] = "shop"
		mm := makeExactTestMySQLManager(t, "tc-uuid-utf8", []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
		dctx := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: sql},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
		}
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: liveNote}}), mm, dctx)
		if err != nil || !ok || okInfo(resp) != "uuid-utf8-ok" {
			t.Fatalf("non-ASCII note with new UUID: want SERVED uuid-utf8-ok, got ok=%v info=%q miss=%s err=%v", ok, okInfo(resp), miss, err)
		}
	})

	// Two candidates in both orders: refusal of "zado" must never block the
	// sibling exact "shipped" recording regardless of candidate order.
	for _, tc := range []struct {
		name    string
		reverse bool
	}{
		{"zado_then_shipped", false},
		{"shipped_then_zado", true},
	} {
		t.Run("two_candidates_"+tc.name, func(t *testing.T) {
			mZ := mkSMSMock("m-zado", "session::1005", "card", "zado", 5007, base.Add(time.Second))
			mS := mkSMSMock("m-shipped", "session::1005", "card", "shipped", 5008, base.Add(2*time.Second))
			own := []*models.Mock{mZ, mS}
			if tc.reverse {
				own = []*models.Mock{mS, mZ}
			}
			mm := makeExactTestMySQLManager(t, "tc-two-"+tc.name, own, nil, own, winStart, winEnd, base.Add(time.Minute))
			liveReq := liveExecReq(7, []mysql.Parameter{
				{Type: 0xfe, Value: "session::1005"},
				{Type: 0xfe, Value: "card"},
				{Type: 0xfe, Value: "shipped"},
			})
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveReq, mm, smsDCtx())
			if err != nil || !ok {
				t.Fatalf("%s: want SERVED m-shipped (5008), got ok=%v miss=%s err=%v", tc.name, ok, miss, err)
			}
			okp, _ := resp.Message.(*mysql.OKPacket)
			if okp == nil || okp.LastInsertID != 5008 {
				t.Fatalf("%s: want last_insert_id=5008, got %+v", tc.name, okp)
			}
		})
	}

	// Marked noise on body.parameters.2.value must still serve "zado" -> "shipped"
	// with learning OFF, while learning ON on an unmarked recording learns and serves.
	t.Run("marked_zado_to_shipped_serves_learning_off", func(t *testing.T) {
		m := mkSMSMock("m-marked-zado", "session::1005", "card", "zado", 5007, base.Add(time.Second))
		m.Spec.ReqBodyNoise = map[string][]string{"body.parameters.2.value": {}}
		mm := makeExactTestMySQLManager(t, "tc-marked-zado", []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
		liveReq := liveExecReq(7, []mysql.Parameter{
			{Type: 0xfe, Value: "session::1005"},
			{Type: 0xfe, Value: "card"},
			{Type: 0xfe, Value: "shipped"},
		})
		resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveReq, mm, smsDCtx())
		if err != nil || !ok {
			t.Fatalf("marked zado -> shipped must SERVE, got ok=%v miss=%s err=%v", ok, miss, err)
		}
		okp, _ := resp.Message.(*mysql.OKPacket)
		if okp == nil || okp.LastInsertID != 5007 {
			t.Fatalf("marked zado -> shipped want last_insert_id=5007, got %+v", okp)
		}
	})

	t.Run("unmarked_zado_to_shipped_learns_with_detection_on", func(t *testing.T) {
		m := mkSMSMock("m-learn-zado", "session::1005", "card", "zado", 5007, base.Add(time.Second))
		mm := makeFilledExactMySQLManager(t, "tc-learn-zado", []*models.Mock{m}, []*models.Mock{m}, winStart, winEnd)
		ks := dynamicval.NewKnownSet()
		ks.Freeze()
		mm.SetInboundOrigin(ks, false)
		liveReq := liveExecReq(7, []mysql.Parameter{
			{Type: 0xfe, Value: "session::1005"},
			{Type: 0xfe, Value: "card"},
			{Type: 0xfe, Value: "shipped"},
		})
		detectEng := replayer.NoiseEngineForTest(true, false)
		resp, ok, miss, err := replayer.MatchWithEngineForTest(ctx, zap.NewNop(), liveReq, mm, smsDCtx(), detectEng)
		if err != nil || !ok {
			t.Fatalf("detection ON zado -> shipped must learn & serve, got ok=%v miss=%s err=%v", ok, miss, err)
		}
		okp, _ := resp.Message.(*mysql.OKPacket)
		if okp == nil || okp.LastInsertID != 5007 {
			t.Fatalf("detection ON zado -> shipped want last_insert_id=5007, got %+v", okp)
		}
	})

	// Code-to-code pairs where one side happens to be valid base64 of printable
	// UTF-8 while its live sibling code is not MUST still be judged raw and
	// served (unlike code-to-word "1KI6" -> "shipped" which stays refused).
	codeToCodeCases := []struct {
		name     string
		recCode  string
		liveCode string
	}{
		{"1KI6_to_7QX2", "1KI6", "7QX2"},
		{"546V_to_8R3T", "546V", "8R3T"},
		{"IE9TYNKL_to_QW4HZ7MB", "IE9TYNKL", "QW4HZ7MB"},
		{"L9GXPE1D_to_T2VKR8JC", "L9GXPE1D", "T2VKR8JC"},
		{"SNS7P3VR_to_HX5N9DGY", "SNS7P3VR", "HX5N9DGY"},
	}
	for _, tc := range codeToCodeCases {
		t.Run("serve_code_to_code_"+tc.name, func(t *testing.T) {
			m6 := mkSMSMock("mock-6", "session::1001", "card", "bomo", 5001, base.Add(time.Second))
			m21 := mkSMSMock("mock-21", "session::1003", "card", "mipa", 5004, base.Add(2*time.Second))
			m36 := mkSMSMock("mock-36", "session::1005", "card", tc.recCode, 5007, base.Add(3*time.Second))
			all := []*models.Mock{m6, m21, m36}
			mm := makeExactTestMySQLManager(t, "get-t-by-id-5", []*models.Mock{m36}, nil, all, winStart, winEnd, base.Add(time.Minute))

			liveReq := liveExecReq(7, []mysql.Parameter{
				{Type: 0xfe, Value: "session::1005"},
				{Type: 0xfe, Value: "card"},
				{Type: 0xfe, Value: tc.liveCode},
			})
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), liveReq, mm, smsDCtx())
			if err != nil || !ok {
				t.Fatalf("%s (%q -> %q): code-to-code MUST SERVE, got ok=%v miss=%s err=%v", tc.name, tc.recCode, tc.liveCode, ok, miss, err)
			}
			okp, _ := resp.Message.(*mysql.OKPacket)
			if okp == nil || okp.LastInsertID != 5007 {
				t.Fatalf("%s: want last_insert_id=5007, got %+v", tc.name, okp)
			}
		})
	}

	// Refusal must never depend on column name.
	for _, col := range []string{"region", "tag", "note", "payload"} {
		t.Run("refuse_col_name_independent_"+col, func(t *testing.T) {
			sql := "INSERT INTO items (" + col + ") VALUES (?)"
			m := mkTestMySQLExecMock(t, "m-col-"+col, sql, []mysql.Parameter{{Type: 0xfe, Value: "zado"}}, "wrong-row", base.Add(time.Second), nil)
			m.Spec.Metadata["database"] = "shop"
			mm := makeExactTestMySQLManager(t, "tc-col-"+col, []*models.Mock{m}, nil, []*models.Mock{m}, winStart, winEnd, base.Add(time.Minute))
			dctx := &wire.DecodeContext{
				Database:           "shop",
				StmtIDToQuery:      map[uint32]string{1: sql},
				PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
			}
			resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), liveExecReq(1, []mysql.Parameter{{Type: 0xfe, Value: "shipped"}}), mm, dctx)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if ok {
				t.Fatalf("col=%s zado -> shipped MUST be REFUSED, got SERVED (%q)", col, okInfo(resp))
			}
		})
	}
}
