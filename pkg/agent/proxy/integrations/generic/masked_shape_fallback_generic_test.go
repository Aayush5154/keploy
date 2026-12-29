package generic

import (
	"context"
	"encoding/binary"
	"testing"
	"unicode/utf16"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/models"
	"go.uber.org/zap"
)

type genericMaskedFallbackStubDB struct {
	integrations.MockMemDb
	fakes   *mocknoise.DeliveredFakes
	mocks   []*models.Mock
	own     map[string]bool
	mapped  map[string]bool
	spent   map[string]bool
	notices []models.UncertainAnswerNotice
}

func (d *genericMaskedFallbackStubDB) DeliveredPIIMaskedFakes() *mocknoise.DeliveredFakes {
	return d.fakes
}
func (d *genericMaskedFallbackStubDB) ExactMatchingArmed() bool      { return true }
func (d *genericMaskedFallbackStubDB) IsOutsideTest() bool           { return false }
func (d *genericMaskedFallbackStubDB) OutsideTestView() (bool, bool) { return false, true }
func (d *genericMaskedFallbackStubDB) OwnedByOpenTest(m *models.Mock) bool {
	return m != nil && d.own[m.Name]
}
func (d *genericMaskedFallbackStubDB) MappedToOtherTest(name string) bool { return d.mapped[name] }
func (d *genericMaskedFallbackStubDB) Spent(m *models.Mock) bool          { return m != nil && d.spent[m.Name] }
func (d *genericMaskedFallbackStubDB) GetPerTestMocksInWindow() ([]*models.Mock, error) {
	return d.mocks, nil
}
func (d *genericMaskedFallbackStubDB) GetSessionMocks() ([]*models.Mock, error) {
	return nil, nil
}
func (d *genericMaskedFallbackStubDB) GetFilteredMocksInWindow() ([]*models.Mock, error) {
	return d.mocks, nil
}
func (d *genericMaskedFallbackStubDB) GetFilteredMocks() ([]*models.Mock, error) { return d.mocks, nil }
func (d *genericMaskedFallbackStubDB) GetUnFilteredMocks() ([]*models.Mock, error) {
	return nil, nil
}
func (d *genericMaskedFallbackStubDB) DeleteFilteredMock(m models.Mock) bool {
	if d.spent[m.Name] {
		return false
	}
	d.spent[m.Name] = true
	return true
}
func (d *genericMaskedFallbackStubDB) UpdateUnFilteredMock(old, _ *models.Mock) bool {
	if old == nil || d.spent[old.Name] {
		return false
	}
	d.spent[old.Name] = true
	return true
}
func (d *genericMaskedFallbackStubDB) RecordUncertainAnswer(n models.UncertainAnswerNotice) {
	d.notices = append(d.notices, n)
}

func mkTDSBatchPacket(sql string) []byte {
	u16 := utf16.Encode([]rune(sql))
	body := make([]byte, 4+len(u16)*2)
	binary.LittleEndian.PutUint32(body[:4], 4) // ALL_HEADERS total len = 4
	for i, c := range u16 {
		binary.LittleEndian.PutUint16(body[4+i*2:], c)
	}
	pkt := make([]byte, 8+len(body))
	pkt[0] = 0x01 // SQL Batch
	pkt[1] = 0x01 // EOM
	binary.BigEndian.PutUint16(pkt[2:4], uint16(len(pkt)))
	copy(pkt[8:], body)
	return pkt
}

func mkGenericMock(name string, reqBytes []byte, resp string) *models.Mock {
	return &models.Mock{
		Name: name,
		Kind: models.GENERIC,
		TestModeInfo: models.TestModeInfo{
			IsFiltered: true,
			Lifetime:   models.LifetimePerTest,
		},
		Spec: models.MockSpec{
			GenericRequests: []models.Payload{{
				Origin:  models.FromClient,
				Message: []models.OutputBinary{{Type: "utf-8", Data: string(reqBytes)}},
			}},
			GenericResponses: []models.Payload{{
				Origin:  models.FromServer,
				Message: []models.OutputBinary{{Type: "utf-8", Data: resp}},
			}},
		},
	}
}

func TestGeneric_MaskedAnswer_CutValueMissingFieldsAndTDS(t *testing.T) {
	df := mocknoise.NewDeliveredFakes()
	df.AddLiteral("+1-555-019-8841")

	mOwnJSON := mkGenericMock(
		"own-cluster-update",
		[]byte(`{"cluster_id":"c-1","status":"ready","capture_mode":"ebpf","daemonset_enabled":true,"phone_last4":"1234"}`),
		`{"ok":"own-cluster-update"}`,
	)
	mOtherJSON := mkGenericMock(
		"other-cluster-update",
		[]byte(`{"cluster_id":"c-other-9","status":"ready","capture_mode":"ebpf","daemonset_enabled":true,"phone_last4":"9999"}`),
		`{"ok":"other-cluster-update"}`,
	)
	mOwnTDS := mkGenericMock(
		"own-tds-otp",
		mkTDSBatchPacket("INSERT INTO otp_log(user_id, phone_last4) VALUES ('cust-1001', '1234')"),
		"TDS_OK_701",
	)
	mOwnTDSNull := mkGenericMock(
		"own-tds-null-upd",
		mkTDSBatchPacket("UPDATE cluster_cfg SET capture_mode='ebpf' WHERE id=101"),
		"TDS_NULL_OK_101",
	)
	mOtherTDSNull := mkGenericMock(
		"other-tds-null-upd",
		mkTDSBatchPacket("UPDATE cluster_cfg SET capture_mode='ebpf' WHERE id=999"),
		"TDS_NULL_OTHER_999",
	)

	db := &genericMaskedFallbackStubDB{
		fakes:  df,
		mocks:  []*models.Mock{mOwnJSON, mOtherJSON, mOwnTDS, mOwnTDSNull, mOtherTDSNull},
		own:    map[string]bool{"own-cluster-update": true, "own-tds-otp": true, "own-tds-null-upd": true},
		mapped: map[string]bool{"other-cluster-update": true, "other-tds-null-upd": true},
		spent:  map[string]bool{},
	}

	// 1. Foreign recorded cluster_id="c-other-9" MUST REFUSE.
	liveForeign := [][]byte{[]byte(`{"cluster_id":"c-other-9","status":"ready","phone_last4":"8841"}`)}
	if ok, _, err := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveForeign, db); err != nil || ok {
		t.Fatalf("foreign cluster_id must refuse, got ok=%v err=%v", ok, err)
	}

	// 2. Own call with MISSING/CLEARED fields (capture_mode, daemonset_enabled
	// omitted) + cut phone_last4="8841" -> 1st SERVED, 2nd REFUSED, notice emitted.
	liveCleared := [][]byte{[]byte(`{"cluster_id":"c-1","status":"ready","phone_last4":"8841"}`)}
	ok1, resp1, err1 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveCleared, db)
	if err1 != nil || !ok1 || len(resp1) == 0 || resp1[0].Message[0].Data != `{"ok":"own-cluster-update"}` {
		t.Fatalf("first missing-fields call must serve own-cluster-update, got ok=%v resp=%+v err=%v", ok1, resp1, err1)
	}
	if len(db.notices) != 1 {
		t.Fatalf("expected 1 uncertain answer notice, got %d", len(db.notices))
	}
	if ok2, _, err2 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveCleared, db); err2 != nil || ok2 {
		t.Fatalf("second missing-fields call must refuse after own mock consumed, got ok=%v err=%v", ok2, err2)
	}

	// 3. SQL Server TDS SQL Batch with cut phone_last4="8841" -> 1st SERVED, 2nd REFUSED.
	liveTDS := [][]byte{mkTDSBatchPacket("INSERT INTO otp_log(user_id, phone_last4) VALUES ('cust-1001', '8841')")}
	okT1, respT1, errT1 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveTDS, db)
	if errT1 != nil || !okT1 || len(respT1) == 0 || respT1[0].Message[0].Data != "TDS_OK_701" {
		t.Fatalf("first TDS cut phone_last4 call must serve own-tds-otp, got ok=%v resp=%+v err=%v", okT1, respT1, errT1)
	}
	if okT2, _, errT2 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveTDS, db); errT2 != nil || okT2 {
		t.Fatalf("second TDS cut phone_last4 call must refuse, got ok=%v err=%v", okT2, errT2)
	}

	// 4. SQL Server TDS with SQL NULL before foreign id=999 MUST REFUSE (no
	// skeleton mismatch or lit.%d index shift), while own id=101 with SQL NULL
	// -> 1st SERVED, 2nd REFUSED.
	liveTDSNullForeign := [][]byte{mkTDSBatchPacket("UPDATE cluster_cfg SET capture_mode=NULL WHERE id=999")}
	if okF, _, errF := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveTDSNullForeign, db); errF != nil || okF {
		t.Fatalf("TDS SQL NULL before foreign id=999 must refuse, got ok=%v err=%v", okF, errF)
	}
	liveTDSNullOwn := [][]byte{mkTDSBatchPacket("UPDATE cluster_cfg SET capture_mode=NULL WHERE id=101")}
	okN1, respN1, errN1 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveTDSNullOwn, db)
	if errN1 != nil || !okN1 || len(respN1) == 0 || respN1[0].Message[0].Data != "TDS_NULL_OK_101" {
		t.Fatalf("TDS SQL NULL before own id=101 call 1 must serve own-tds-null-upd, got ok=%v resp=%+v err=%v", okN1, respN1, errN1)
	}
	if okN2, _, errN2 := tryGenericMaskedOwnFallback(context.Background(), zap.NewNop(), liveTDSNullOwn, db); errN2 != nil || okN2 {
		t.Fatalf("TDS SQL NULL before own id=101 call 2 must refuse, got ok=%v err=%v", okN2, errN2)
	}
}
