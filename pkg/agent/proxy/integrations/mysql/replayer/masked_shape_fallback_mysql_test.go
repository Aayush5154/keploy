package replayer_test

import (
	"context"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

// TestMySQL_MaskedAnswer_CutLast4UUIDAndCOMQuery verifies cut/derived values
// and SQL NULL handling after a masked MySQL answer:
//  1. SELECT phone FROM users WHERE id=? returns a masked phone number.
//  2. Prepared INSERT INTO otp_log(user_id, phone_last4) VALUES (?, ?) with the
//     fake's last 4 digits (recorded "1234", live "8841") is served ONCE from
//     the open test's own unused recording, then REFUSED on the 2nd call.
//  3. Same with a new app-made UUID in order_id beside phone_last4="8841":
//     served ONCE, then REFUSED on the 2nd call.
//  4. Same with a foreign recorded user_id ("cust-1002" from another test):
//     REFUSED immediately.
//  5. COM_QUERY with username = email.split("@")[0] letters-only derived value:
//     served ONCE, then REFUSED on the 2nd call.
func TestMySQL_MaskedAnswer_CutLast4UUIDAndCOMQuery(t *testing.T) {
	ctx := context.Background()
	recBase := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

	// 1. Masked phone read owned by test-1.
	mMaskedPhone := mkPauseQueryMock("mysql-masked-phone", "SELECT phone FROM users WHERE id=1", 0, 1, 0x0002, recBase.Add(1*time.Second), nil)
	mMaskedPhone.TestModeInfo.Lifetime = models.LifetimePerTest
	mMaskedPhone.TestModeInfo.IsFiltered = true
	mMaskedPhone.Spec.Metadata[models.PIIMetadataKey] = "v1:deadbeef"
	mMaskedPhone.Spec.Metadata[models.PIIFieldsMetadataKey] = "response.phone"
	mMaskedPhone.Noise = []string{`^\+1-555-019-8841$`}
	mMaskedPhone.Spec.MySQLResponses[0].Payload = "+1-555-019-8841"

	// 2. Own prepared statement INSERT INTO otp_log(user_id, phone_last4).
	const otpSQL = "INSERT INTO otp_log(user_id, phone_last4) VALUES (?, ?)"
	mOwnOTP := mkPauseExecMock("own-otp-1", otpSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "cust-1001"},
		{Type: uint16(mysql.FieldTypeString), Value: "1234"},
	}, 701, 1, 0x0002, recBase.Add(2*time.Second), nil)
	mOwnOTP.TestModeInfo.Lifetime = models.LifetimePerTest
	mOwnOTP.TestModeInfo.IsFiltered = true

	// Another test's OTP recording for cust-1002 (never servable to test-1).
	mOtherOTP := mkPauseExecMock("other-otp-2", otpSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "cust-1002"},
		{Type: uint16(mysql.FieldTypeString), Value: "5678"},
	}, 702, 1, 0x0002, recBase.Add(20*time.Second), nil)
	mOtherOTP.TestModeInfo.Lifetime = models.LifetimePerTest
	mOtherOTP.TestModeInfo.IsFiltered = true

	// 3. Own prepared statement with order_id UUID + phone_last4.
	const orderOTPSQL = "INSERT INTO order_otp(order_id, phone_last4) VALUES (?, ?)"
	mOwnOrderOTP := mkPauseExecMock("own-order-otp-1", orderOTPSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "11111111-1111-4111-8111-111111111111"},
		{Type: uint16(mysql.FieldTypeString), Value: "1234"},
	}, 801, 1, 0x0002, recBase.Add(3*time.Second), nil)
	mOwnOrderOTP.TestModeInfo.Lifetime = models.LifetimePerTest
	mOwnOrderOTP.TestModeInfo.IsFiltered = true

	// 4. Own COM_QUERY with derived username = email.split("@")[0].
	mOwnUserQ := mkPauseQueryMock("own-user-q-1", "INSERT INTO audit_users(username, role) VALUES ('realalice', 'member')", 901, 1, 0x0002, recBase.Add(4*time.Second), nil)
	mOwnUserQ.TestModeInfo.Lifetime = models.LifetimePerTest
	mOwnUserQ.TestModeInfo.IsFiltered = true

	// 5. Own + foreign COM_QUERY with SQL NULL before WHERE id=<id> so positional
	// literal indices must NOT shift when capture_mode is cleared to NULL.
	mOwnNullQ := mkPauseQueryMock("own-null-q-1", "UPDATE cluster_cfg SET capture_mode='ebpf' WHERE id=101", 951, 1, 0x0002, recBase.Add(5*time.Second), nil)
	mOwnNullQ.TestModeInfo.Lifetime = models.LifetimePerTest
	mOwnNullQ.TestModeInfo.IsFiltered = true
	mOtherNullQ := mkPauseQueryMock("other-null-q-2", "UPDATE cluster_cfg SET capture_mode='ebpf' WHERE id=999", 952, 1, 0x0002, recBase.Add(25*time.Second), nil)
	mOtherNullQ.TestModeInfo.Lifetime = models.LifetimePerTest
	mOtherNullQ.TestModeInfo.IsFiltered = true

	// 6. Own + foreign COM_STMT_EXECUTE with SQL NULL parameter before user_id.
	const nullExecSQL = "UPDATE cluster_cfg SET capture_mode=? WHERE id=?"
	mOwnNullExec := mkPauseExecMock("own-null-exec-1", nullExecSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "ebpf"},
		{Type: uint16(mysql.FieldTypeString), Value: "101"},
	}, 961, 1, 0x0002, recBase.Add(6*time.Second), nil)
	mOwnNullExec.TestModeInfo.Lifetime = models.LifetimePerTest
	mOwnNullExec.TestModeInfo.IsFiltered = true
	mOtherNullExec := mkPauseExecMock("other-null-exec-2", nullExecSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "ebpf"},
		{Type: uint16(mysql.FieldTypeString), Value: "999"},
	}, 962, 1, 0x0002, recBase.Add(26*time.Second), nil)
	mOtherNullExec.TestModeInfo.Lifetime = models.LifetimePerTest
	mOtherNullExec.TestModeInfo.IsFiltered = true

	ownMocks := []*models.Mock{mMaskedPhone, mOwnOTP, mOwnOrderOTP, mOwnUserQ, mOwnNullQ, mOwnNullExec}
	otherMocks := []*models.Mock{mOtherOTP, mOtherNullQ, mOtherNullExec}
	mm, _, _ := setupPauseManager(t, true, recBase, otherMocks)
	mm.SetMocksWithWindow(ownMocks, otherMocks, models.BaseTime, recBase.Add(time.Hour))
	mm.ServeExactTest("test-1", ownMocks)

	// Step A: Serve masked phone read -> ExactMatchingArmed stays true.
	reqPhone, dcPhone := mkPauseQueryLive("SELECT phone FROM users WHERE id=1")
	if _, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqPhone, mm, dcPhone); err != nil || !ok {
		t.Fatalf("masked phone read failed: ok=%v err=%v miss=%s", ok, err, miss)
	}
	if !mm.ExactMatchingArmed() || mm.ExactMatchingSuppressed() {
		t.Fatalf("masked phone read must keep ExactMatchingArmed=true and ExactMatchingSuppressed=false")
	}

	// Step B: Foreign recorded user_id="cust-1002" with cut phone_last4 MUST REFUSE.
	reqForeign, dcForeign := mkPauseExecLive(otpSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "cust-1002"},
		{Type: uint16(mysql.FieldTypeString), Value: "8841"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqForeign, mm, dcForeign); err != nil || ok || resp != nil {
		t.Fatalf("foreign recorded cust-1002 must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}

	// Step C: Own cust-1001 with cut phone_last4="8841" -> 1st SERVED (701), 2nd REFUSED.
	reqOTP1, dcOTP1 := mkPauseExecLive(otpSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "cust-1001"},
		{Type: uint16(mysql.FieldTypeString), Value: "8841"},
	})
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqOTP1, mm, dcOTP1); err != nil || !ok || okLastIDOf(resp) != 701 {
		t.Fatalf("first cut phone_last4 call must serve own-otp-1 (701), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
	reqOTP2, dcOTP2 := mkPauseExecLive(otpSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "cust-1001"},
		{Type: uint16(mysql.FieldTypeString), Value: "8841"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqOTP2, mm, dcOTP2); err != nil || ok || resp != nil {
		t.Fatalf("second cut phone_last4 call must refuse after own-otp-1 consumed, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}

	// Step D: New app-made UUID order_id + cut phone_last4="8841" -> 1st SERVED (801), 2nd REFUSED.
	reqOrd1, dcOrd1 := mkPauseExecLive(orderOTPSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"},
		{Type: uint16(mysql.FieldTypeString), Value: "8841"},
	})
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqOrd1, mm, dcOrd1); err != nil || !ok || okLastIDOf(resp) != 801 {
		t.Fatalf("first new UUID + cut phone_last4 call must serve own-order-otp-1 (801), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
	reqOrd2, dcOrd2 := mkPauseExecLive(orderOTPSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"},
		{Type: uint16(mysql.FieldTypeString), Value: "8841"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqOrd2, mm, dcOrd2); err != nil || ok || resp != nil {
		t.Fatalf("second new UUID + cut phone_last4 call must refuse after own-order-otp-1 consumed, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}

	// Step E: COM_QUERY with derived username -> 1st SERVED (901), 2nd REFUSED.
	reqUQ1, dcUQ1 := mkPauseQueryLive("INSERT INTO audit_users(username, role) VALUES ('fakealice', 'member')")
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqUQ1, mm, dcUQ1); err != nil || !ok || okLastIDOf(resp) != 901 {
		t.Fatalf("first COM_QUERY derived username must serve own-user-q-1 (901), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
	reqUQ2, dcUQ2 := mkPauseQueryLive("INSERT INTO audit_users(username, role) VALUES ('fakealice', 'member')")
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqUQ2, mm, dcUQ2); err != nil || ok || resp != nil {
		t.Fatalf("second COM_QUERY derived username must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}

	// Step F: COM_QUERY with SQL NULL before foreign id=999 MUST REFUSE (no lit.%d shift),
	// while own id=101 with SQL NULL -> 1st SERVED (951), 2nd REFUSED.
	reqNullForeignQ, dcNullForeignQ := mkPauseQueryLive("UPDATE cluster_cfg SET capture_mode=NULL WHERE id=999")
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullForeignQ, mm, dcNullForeignQ); err != nil || ok || resp != nil {
		t.Fatalf("COM_QUERY SQL NULL before foreign id=999 must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}
	reqNullOwnQ1, dcNullOwnQ1 := mkPauseQueryLive("UPDATE cluster_cfg SET capture_mode=NULL WHERE id=101")
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullOwnQ1, mm, dcNullOwnQ1); err != nil || !ok || okLastIDOf(resp) != 951 {
		t.Fatalf("COM_QUERY SQL NULL before own id=101 call 1 must serve own-null-q-1 (951), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
	reqNullOwnQ2, dcNullOwnQ2 := mkPauseQueryLive("UPDATE cluster_cfg SET capture_mode=NULL WHERE id=101")
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullOwnQ2, mm, dcNullOwnQ2); err != nil || ok || resp != nil {
		t.Fatalf("COM_QUERY SQL NULL before own id=101 call 2 must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}

	// Step G: COM_STMT_EXECUTE with SQL NULL (nil) param before foreign id="999" MUST REFUSE,
	// while own id="101" with nil param -> 1st SERVED (961), 2nd REFUSED.
	reqNullForeignE, dcNullForeignE := mkPauseExecLive(nullExecSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeNULL), Value: nil},
		{Type: uint16(mysql.FieldTypeString), Value: "999"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullForeignE, mm, dcNullForeignE); err != nil || ok || resp != nil {
		t.Fatalf("COM_STMT_EXECUTE SQL NULL before foreign id=999 must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}
	reqNullOwnE1, dcNullOwnE1 := mkPauseExecLive(nullExecSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeNULL), Value: nil},
		{Type: uint16(mysql.FieldTypeString), Value: "101"},
	})
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullOwnE1, mm, dcNullOwnE1); err != nil || !ok || okLastIDOf(resp) != 961 {
		t.Fatalf("COM_STMT_EXECUTE SQL NULL before own id=101 call 1 must serve own-null-exec-1 (961), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
	reqNullOwnE2, dcNullOwnE2 := mkPauseExecLive(nullExecSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeNULL), Value: nil},
		{Type: uint16(mysql.FieldTypeString), Value: "101"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqNullOwnE2, mm, dcNullOwnE2); err != nil || ok || resp != nil {
		t.Fatalf("COM_STMT_EXECUTE SQL NULL before own id=101 call 2 must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}
}

// TestMySQL_MaskedAnswer_SpentSelectsDoNotPolluteInsertFallback reproduces the
// 3-call sequence where two spent SELECTs (lit.0=1) precede an INSERT with a
// new UUID at lit.0 and a username derived from the masked email at lit.1: the
// INSERT must be served from its own recording and never refused by cross-statement
// positional literal mixing.
func TestMySQL_MaskedAnswer_SpentSelectsDoNotPolluteInsertFallback(t *testing.T) {
	ctx := context.Background()
	recBase := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	mEmail := mkPauseQueryMock("mysql-masked-email", "SELECT email FROM users WHERE id=1", 0, 1, 0x0002, recBase.Add(1*time.Second), nil)
	mEmail.TestModeInfo.Lifetime = models.LifetimePerTest
	mEmail.TestModeInfo.IsFiltered = true
	mEmail.Spec.Metadata[models.PIIMetadataKey] = "v1:deadcafe"
	mEmail.Spec.Metadata[models.PIIFieldsMetadataKey] = "response.email"
	mEmail.Noise = []string{`^fake\.alice@example\.com$`}
	mEmail.Spec.MySQLResponses[0].Payload = "fake.alice@example.com"

	mRole := mkPauseQueryMock("mysql-select-role", "SELECT role FROM users WHERE id=1", 0, 1, 0x0002, recBase.Add(2*time.Second), nil)
	mRole.TestModeInfo.Lifetime = models.LifetimePerTest
	mRole.TestModeInfo.IsFiltered = true

	mIns := mkPauseQueryMock("mysql-otp-ins", "INSERT INTO otp_log(otp_id, username) VALUES ('11111111-1111-4111-8111-111111111111', 'realalice')", 991, 1, 0x0002, recBase.Add(3*time.Second), nil)
	mIns.TestModeInfo.Lifetime = models.LifetimePerTest
	mIns.TestModeInfo.IsFiltered = true

	ownMocks := []*models.Mock{mEmail, mRole, mIns}
	mm, _, _ := setupPauseManager(t, true, recBase, nil)
	mm.SetMocksWithWindow(ownMocks, nil, models.BaseTime, recBase.Add(time.Hour))
	mm.ServeExactTest("test-mysql-shape-isolation", ownMocks)

	req1, dc1 := mkPauseQueryLive("SELECT email FROM users WHERE id=1")
	if _, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req1, mm, dc1); err != nil || !ok {
		t.Fatalf("call 1 SELECT email failed: ok=%v err=%v miss=%s", ok, err, miss)
	}
	req2, dc2 := mkPauseQueryLive("SELECT role FROM users WHERE id=1")
	if _, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req2, mm, dc2); err != nil || !ok {
		t.Fatalf("call 2 SELECT role failed: ok=%v err=%v miss=%s", ok, err, miss)
	}
	req3, dc3 := mkPauseQueryLive("INSERT INTO otp_log(otp_id, username) VALUES ('aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee', 'fake.alice')")
	if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req3, mm, dc3); err != nil || !ok || okLastIDOf(resp) != 991 {
		t.Fatalf("call 3 INSERT with new UUID + derived username must serve mysql-otp-ins (991), got ok=%v id=%v err=%v miss=%s", ok, okLastIDOf(resp), err, miss)
	}
}

// TestMySQL_MaskedAnswer_PreparedLeftOutTwiceWithSpentSelect verifies that two
// prepared INSERTs carrying the same 4-digit cut value ("5649") alongside a
// spent prepared SELECT do not mix statements when replaying a new derived
// 4-digit value ("1063") twice (both writes served in recorded order, 3rd refused).
func TestMySQL_MaskedAnswer_PreparedLeftOutTwiceWithSpentSelect(t *testing.T) {
	ctx := context.Background()
	recBase := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

	const selSQL = "SELECT phone FROM users WHERE id=?"
	const insSQL = "INSERT INTO sms(last4) VALUES (?)"

	mSel := mkPauseExecMock("mysql-prep-sel-phone", selSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "12"},
	}, 0, 1, 0x0002, recBase.Add(1*time.Second), nil)
	mSel.TestModeInfo.Lifetime = models.LifetimePerTest
	mSel.TestModeInfo.IsFiltered = true
	mSel.Spec.Metadata[models.PIIMetadataKey] = "v1:deadbeef"
	mSel.Spec.Metadata[models.PIIFieldsMetadataKey] = "response.phone"
	mSel.Noise = []string{`^\+1-555-019-1063$`}
	mSel.Spec.MySQLResponses[0].Payload = "+1-555-019-1063"

	mIns1 := mkPauseExecMock("mysql-prep-ins-1", insSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "5649"},
	}, 1201, 1, 0x0002, recBase.Add(2*time.Second), nil)
	mIns1.TestModeInfo.Lifetime = models.LifetimePerTest
	mIns1.TestModeInfo.IsFiltered = true

	mIns2 := mkPauseExecMock("mysql-prep-ins-2", insSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "5649"},
	}, 1202, 1, 0x0002, recBase.Add(3*time.Second), nil)
	mIns2.TestModeInfo.Lifetime = models.LifetimePerTest
	mIns2.TestModeInfo.IsFiltered = true

	ownMocks := []*models.Mock{mSel, mIns1, mIns2}
	mm, _, _ := setupPauseManager(t, true, recBase, nil)
	mm.SetMocksWithWindow(ownMocks, nil, models.BaseTime, recBase.Add(time.Hour))
	mm.ServeExactTest("test-mysql-left-out-twice", ownMocks)

	reqSel, dcSel := mkPauseExecLive(selSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "12"},
	})
	if _, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqSel, mm, dcSel); err != nil || !ok {
		t.Fatalf("prepared SELECT failed: ok=%v err=%v miss=%s", ok, err, miss)
	}

	for i, wantID := range []uint64{1201, 1202} {
		reqIns, dcIns := mkPauseExecLive(insSQL, []mysql.Parameter{
			{Type: uint16(mysql.FieldTypeString), Value: "1063"},
		})
		if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), reqIns, mm, dcIns); err != nil || !ok || okLastIDOf(resp) != wantID {
			t.Fatalf("prepared INSERT %d with derived 1063 must serve %d, got ok=%v id=%v err=%v miss=%s", i+1, wantID, ok, okLastIDOf(resp), err, miss)
		}
	}
	reqExtra, dcExtra := mkPauseExecLive(insSQL, []mysql.Parameter{
		{Type: uint16(mysql.FieldTypeString), Value: "1063"},
	})
	if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), reqExtra, mm, dcExtra); err != nil || ok || resp != nil {
		t.Fatalf("3rd prepared INSERT must refuse, got ok=%v id=%v err=%v", ok, okLastIDOf(resp), err)
	}
}
