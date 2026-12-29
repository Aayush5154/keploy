package replayer_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mocknoise"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/replayer"
	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/mysql/wire"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.uber.org/zap"
)

func mkRealMaskedExecSelectMock(name, query, custUUID, maskedEmail, rowVal string, ts time.Time, sortOrd int64) *models.Mock {
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header: &mysql.PacketInfo{
				Header: &mysql.Header{PayloadLength: 64, SequenceID: 0},
				Type:   "COM_STMT_EXECUTE",
			},
			Message: &mysql.StmtExecutePacket{
				StatementID: 1,
				Parameters: []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: custUUID},
					{Type: uint16(mysql.FieldTypeVarString), Value: maskedEmail},
				},
			},
		},
	}
	req.SetStoredQuery(query)
	return &models.Mock{
		Version: models.GetVersion(),
		Kind:    models.MySQL,
		Name:    name,
		Noise:   []string{`^redacted@example\.invalid$`},
		Spec: models.MockSpec{
			Metadata: map[string]string{
				"database":                     "shop",
				"connID":                       "c1",
				mocknoise.PIIMetadataKey:       "v1:deadbeef",
				mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
			},
			MySQLRequests: []mysql.Request{req},
			MySQLResponses: []mysql.Response{
				{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{
							Header: &mysql.Header{PayloadLength: uint32(len(rowVal) + 8), SequenceID: 1},
							Type:   "TextResultSet",
						},
						Message: &mysql.TextResultSet{
							Columns: []*mysql.ColumnDefinition41{
								{Name: "value", Type: byte(mysql.FieldTypeVarString)},
							},
							Rows: []*mysql.TextRow{
								{Values: []mysql.ColumnEntry{{Name: "value", Value: rowVal}}},
							},
						},
					},
				},
			},
			ReqTimestampMock: ts,
			ResTimestampMock: ts.Add(time.Millisecond),
		},
		TestModeInfo: models.TestModeInfo{
			ID:        int(sortOrd),
			SortOrder: sortOrd,
			Lifetime:  models.LifetimeSession,
		},
	}
}

func mkRealMaskedExecSelectLive(query, custUUID, liveEmail string) (mysql.Request, *wire.DecodeContext) {
	req := mysql.Request{
		PacketBundle: mysql.PacketBundle{
			Header: &mysql.PacketInfo{
				Header: &mysql.Header{PayloadLength: 64, SequenceID: 0},
				Type:   "COM_STMT_EXECUTE",
			},
			Message: &mysql.StmtExecutePacket{
				StatementID: 1,
				Parameters: []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: custUUID},
					{Type: uint16(mysql.FieldTypeVarString), Value: liveEmail},
				},
			},
		},
	}
	req.SetStoredQuery(query)
	dc := &wire.DecodeContext{
		Database:      "shop",
		StmtIDToQuery: map[uint32]string{1: query},
	}
	return req, dc
}

// TestMySQL_RealMaskedRequest_200CallersOneSharedPass verifies that when every
// recording in a >256 off-heap shape carries a real masked request value
// (masked email in WHERE cust = ? AND email = ?), 200 concurrent callers with
// distinct never-recorded customer UUIDs share one batched/indexed pass with
// bounded disk loads, zero per-caller slow-path walks, and 200/200 refused
// (0 foreign rows), while a recorded customer with a different live email still
// receives its exact recorded row.
func TestMySQL_RealMaskedRequest_200CallersOneSharedPass(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}

	const (
		numRecs     = 300
		numCallers  = 200
		maskedEmail = "redacted@example.invalid"
		execQuery   = "SELECT value FROM accounts WHERE cust = ? AND email = ?"
	)

	for _, openTest := range []bool{false, true} {
		stateName := "between"
		if openTest {
			stateName = "open"
		}
		for _, isQuery := range []bool{false, true} {
			protoName := "exec"
			if isQuery {
				protoName = "query"
			}
			t.Run(stateName+"/"+protoName, func(t *testing.T) {
				var allMocks []*models.Mock
				var poolNames []string
				for i := 0; i < numRecs; i++ {
					custUUID := fmt.Sprintf("11111111-2222-4333-8444-%012d", i+1)
					name := fmt.Sprintf("real-mask-%04d", i)
					ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
					rowVal := fmt.Sprintf("row-cust-%04d", i+1)
					var m *models.Mock
					if isQuery {
						sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = '%s'", custUUID, maskedEmail)
						m = mkBodyKeyTextSelectMock(name, sqlText, rowVal, ts, int64(i+1))
						m.Noise = []string{`^redacted@example\.invalid$`}
						m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
						m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: mysql.email"
					} else {
						m = mkRealMaskedExecSelectMock(name, execQuery, custUUID, maskedEmail, rowVal, ts, int64(i+1))
					}
					if !mocknoise.HasMaskedRequestValues(m) {
						t.Fatalf("setup bug: expected HasMaskedRequestValues=true for %s", name)
					}
					allMocks = append(allMocks, m)
					poolNames = append(poolNames, name)
				}

				mm, _, diskLoads, shapeScans := setupMySQLBodyKeyDiskEnv(
					t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
				)

				start := make(chan struct{})
				var wg sync.WaitGroup
				var wrongCount atomic.Int64
				for c := 0; c < numCallers; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						unrecCust := fmt.Sprintf("99999999-8888-4777-8666-%012d", ci+1)
						liveEmail := fmt.Sprintf("live-%03d@corp.example", ci+1)
						var req mysql.Request
						var dc *wire.DecodeContext
						if isQuery {
							sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = '%s'", unrecCust, liveEmail)
							req, dc = mkBodyKeyTextSelectLive(sqlText)
						} else {
							req, dc = mkRealMaskedExecSelectLive(execQuery, unrecCust, liveEmail)
						}
						resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
						if err != nil {
							t.Errorf("caller %d err: %v", ci, err)
							return
						}
						if ok && resp != nil {
							wrongCount.Add(1)
						}
					}(c)
				}
				close(start)
				wg.Wait()

				if got := wrongCount.Load(); got != 0 {
					t.Fatalf("expected 0 foreign rows for 200 unrecorded customers, got %d", got)
				}
				loads := diskLoads.Load()
				scans := shapeScans.Load()
				const maxLoads = numRecs * 8
				if loads > maxLoads {
					t.Fatalf("200 concurrent callers did per-caller disk walks: diskLoads=%d (limit %d), shapeScans=%d", loads, maxLoads, scans)
				}

				recCust := fmt.Sprintf("11111111-2222-4333-8444-%012d", 1)
				var req mysql.Request
				var dc *wire.DecodeContext
				if isQuery {
					sqlText := fmt.Sprintf("SELECT value FROM accounts WHERE cust = '%s' AND email = 'fresh-alice@corp.example'", recCust)
					req, dc = mkBodyKeyTextSelectLive(sqlText)
				} else {
					req, dc = mkRealMaskedExecSelectLive(execQuery, recCust, "fresh-alice@corp.example")
				}
				resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
				if err != nil {
					t.Fatalf("recorded customer call err: %v", err)
				}
				if !ok || resp == nil {
					t.Fatalf("expected recorded customer with different live email to be served, got refused")
				}
				var gotVal string
				if rs, okRS := resp.Message.(*mysql.TextResultSet); okRS && len(rs.Rows) > 0 && len(rs.Rows[0].Values) > 0 {
					gotVal, _ = rs.Rows[0].Values[0].Value.(string)
				}
				if gotVal != "row-cust-0001" {
					t.Fatalf("recorded customer got wrong row %q, want %q", gotVal, "row-cust-0001")
				}
			})
		}
	}
}

// TestMySQL_PerSlotMaskedWritesAndJSONReads_OffHeap verifies off-heap
// per-slot masking behavior across 300+ recordings and 200 concurrent callers:
//   - onewhash_scalar: repeating UUID column + masked bcrypt password_hash ->
//     200/200 never-recorded UUIDs refused (between and open); recorded UUID
//     with live hash confirmed; bounded disk loads.
//   - onewhash_json: single JSON column holding repeating customer_id UUID +
//     masked bcrypt password_hash -> 200/200 never-recorded customer_id UUIDs
//     refused (between and open); recorded customer_id with live hash confirmed.
//   - newwhash: distinct app-made UUIDs + masked bcrypt password_hash ->
//     200/200 confirmed with bounded disk loads.
//   - one3kans: answer-only masked reads (keployPII+keployPIINoise and
//     keployRedaction variants) in between and open, 1c and 200c -> 0 wrong
//     rows, exact recorded row, 0 slow-path calls, bounded disk loads.
//   - one3kmail: JSON payload with unmasked customer UUID + masked email ->
//     200c unrecorded refused (0 slow-path calls) AND 200c recorded served
//     with exact row (0 slow-path calls, bounded disk loads).
//   - single_col_masked_email: 1-column masked read (WHERE email = ?) ->
//     200c served via capped shared wave (0 slow-path calls, bounded loads).
func TestMySQL_PerSlotMaskedWritesAndJSONReads_OffHeap(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}
	const (
		numRecs         = 300
		numCallers      = 200
		writeSQL        = "INSERT INTO pw_log(id, password_hash) VALUES (?, ?)"
		writeJSONSQL    = "INSERT INTO pw_json_log(payload) VALUES (?)"
		maskedHash      = "$2b$10$REDACTEDBCRYPTHASHVALUE000000000000000000000000000000"
		maskedHashNoise = `^\$2b\$10\$REDACTEDBCRYPTHASHVALUE000000000000000000000000000000$`
		jsonSQL         = "SELECT value FROM json_accounts WHERE payload = ?"
		ansSQL          = "SELECT value, email FROM ans_accounts WHERE cust = ? AND reqid = ?"
		oneColEmailSQL  = "SELECT value FROM users_by_email WHERE email = ?"
		maskedMail      = "redacted@example.invalid"
	)

	mkMaskedWrite := func(name, idVal string, ts time.Time, ord int64) *models.Mock {
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: idVal},
						{Type: uint16(mysql.FieldTypeVarString), Value: maskedHash},
					},
				},
			},
		}
		req.SetStoredQuery(writeSQL)
		return &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    name,
			Noise:   []string{maskedHashNoise},
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"database":                     "shop",
					"connID":                       "c1",
					mocknoise.PIIMetadataKey:       "v1:deadbeef",
					mocknoise.PIINoiseMetadataKey:  "1",
					mocknoise.PIIFieldsMetadataKey: "password: mysql.password",
				},
				MySQLRequests: []mysql.Request{req},
				MySQLResponses: []mysql.Response{{
					PacketBundle: mysql.PacketBundle{
						Header:  &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 7, SequenceID: 1}, Type: "OK"},
						Message: &mysql.OKPacket{AffectedRows: 1, StatusFlags: 0x0002},
					},
				}},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
			},
			TestModeInfo: models.TestModeInfo{ID: int(ord), SortOrder: ord, Lifetime: models.LifetimeSession},
		}
	}

	mkLiveWrite := func(idVal, liveHash string) (mysql.Request, *wire.DecodeContext) {
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters: []mysql.Parameter{
						{Type: uint16(mysql.FieldTypeVarString), Value: idVal},
						{Type: uint16(mysql.FieldTypeVarString), Value: liveHash},
					},
				},
			},
		}
		req.SetStoredQuery(writeSQL)
		dc := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: writeSQL},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 2}},
		}
		return req, dc
	}

	mkMaskedJSONWrite := func(name, custID, reqID string, ts time.Time, ord int64) *models.Mock {
		payload := fmt.Sprintf(`{"customer_id":"%s","request_id":"%s","password_hash":"%s"}`, custID, reqID, maskedHash)
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
				},
			},
		}
		req.SetStoredQuery(writeJSONSQL)
		return &models.Mock{
			Version: models.GetVersion(),
			Kind:    models.MySQL,
			Name:    name,
			Noise:   []string{maskedHashNoise},
			Spec: models.MockSpec{
				Metadata: map[string]string{
					"database":                     "shop",
					"connID":                       "c1",
					mocknoise.PIIMetadataKey:       "v1:deadbeef",
					mocknoise.PIINoiseMetadataKey:  "1",
					mocknoise.PIIFieldsMetadataKey: "password: mysql.password",
				},
				MySQLRequests: []mysql.Request{req},
				MySQLResponses: []mysql.Response{{
					PacketBundle: mysql.PacketBundle{
						Header:  &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 7, SequenceID: 1}, Type: "OK"},
						Message: &mysql.OKPacket{AffectedRows: 1, StatusFlags: 0x0002},
					},
				}},
				ReqTimestampMock: ts,
				ResTimestampMock: ts.Add(time.Millisecond),
			},
			TestModeInfo: models.TestModeInfo{ID: int(ord), SortOrder: ord, Lifetime: models.LifetimeSession},
		}
	}

	mkLiveJSONWrite := func(custID, reqID, liveHash string) (mysql.Request, *wire.DecodeContext) {
		payload := fmt.Sprintf(`{"customer_id":"%s","request_id":"%s","password_hash":"%s"}`, custID, reqID, liveHash)
		req := mysql.Request{
			PacketBundle: mysql.PacketBundle{
				Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
				Message: &mysql.StmtExecutePacket{
					StatementID: 1,
					Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
				},
			},
		}
		req.SetStoredQuery(writeJSONSQL)
		dc := &wire.DecodeContext{
			Database:           "shop",
			StmtIDToQuery:      map[uint32]string{1: writeJSONSQL},
			PreparedStatements: map[uint32]*mysql.StmtPrepareOkPacket{1: {StatementID: 1, NumParams: 1}},
		}
		return req, dc
	}

	for _, openTest := range []bool{false, true} {
		state := "between"
		if openTest {
			state = "open"
		}

		t.Run("onewhash_scalar/"+state, func(t *testing.T) {
			recRefID := "11111111-2222-4333-8444-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				name := fmt.Sprintf("onewhash-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				allMocks = append(allMocks, mkMaskedWrite(name, recRefID, ts, int64(i+1)))
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			start := make(chan struct{})
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					unrecID := fmt.Sprintf("99999999-8888-4777-8666-%012d", ci+1)
					liveHash := fmt.Sprintf("$2b$10$LIVEHASH%044d", ci+1)
					req, dc := mkLiveWrite(unrecID, liveHash)
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := confirmed.Load(); got != 0 {
				t.Fatalf("onewhash_scalar %s: expected 0 confirmed for never-recorded reference IDs, got %d", state, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*4 {
				t.Fatalf("onewhash_scalar %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*4)
			}

			req, dc := mkLiveWrite(recRefID, "$2b$10$FRESHREALBCRYPTHASH0000000000000000000000000000000")
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil || !ok || resp == nil {
				t.Fatalf("onewhash_scalar %s: recorded reference ID with new password_hash must be confirmed, got ok=%v err=%v miss=%s", state, ok, err, miss)
			}
		})

		t.Run("onewhash_json/"+state, func(t *testing.T) {
			recCustID := "11111111-2222-4333-8444-000000000009"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				name := fmt.Sprintf("onewhash-json-%04d", i)
				reqID := fmt.Sprintf("44444444-5555-4666-8777-%012d", i+1)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				allMocks = append(allMocks, mkMaskedJSONWrite(name, recCustID, reqID, ts, int64(i+1)))
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			start := make(chan struct{})
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					unrecCust := fmt.Sprintf("99999999-8888-4777-8666-%012d", ci+1)
					liveReqID := fmt.Sprintf("55555555-6666-4777-8888-%012d", ci+1)
					liveHash := fmt.Sprintf("$2b$10$LIVEJSONHASH%040d", ci+1)
					req, dc := mkLiveJSONWrite(unrecCust, liveReqID, liveHash)
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := confirmed.Load(); got != 0 {
				t.Fatalf("onewhash_json %s: expected 0 confirmed for never-recorded customer_id in JSON write, got %d", state, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*4 {
				t.Fatalf("onewhash_json %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*4)
			}

			req, dc := mkLiveJSONWrite(recCustID, "66666666-7777-4888-8999-000000000001", "$2b$10$FRESHREALBCRYPTHASH0000000000000000000000000000000")
			resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
			if err != nil || !ok || resp == nil {
				t.Fatalf("onewhash_json %s: recorded customer_id with new password_hash in JSON write must be confirmed, got ok=%v err=%v miss=%s", state, ok, err, miss)
			}
		})

		t.Run("newwhash/"+state, func(t *testing.T) {
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				appID := fmt.Sprintf("22222222-3333-4444-8555-%012d", i+1)
				name := fmt.Sprintf("newwhash-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				allMocks = append(allMocks, mkMaskedWrite(name, appID, ts, int64(i+1)))
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			start := make(chan struct{})
			var wg sync.WaitGroup
			var confirmed atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					newID := fmt.Sprintf("77777777-8888-4999-8aaa-%012d", ci+1)
					liveHash := fmt.Sprintf("$2b$10$NEWLIVEHASH%041d", ci+1)
					req, dc := mkLiveWrite(newID, liveHash)
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						confirmed.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := confirmed.Load(); got != numCallers {
				t.Fatalf("newwhash %s: expected %d confirmed for distinct app-made IDs, got %d", state, numCallers, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*4 {
				t.Fatalf("newwhash %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*4)
			}
		})

		for _, variant := range []string{"pii_answer_only", "redaction_answer_only"} {
			t.Run("one3kans/"+variant+"/"+state, func(t *testing.T) {
				recCust := "33333333-4444-4555-8666-000000000011"
				var allMocks []*models.Mock
				var poolNames []string
				for i := 0; i < numRecs; i++ {
					reqID := fmt.Sprintf("44444444-5555-4666-8777-%012d", i+1)
					name := fmt.Sprintf("one3kans-%04d", i)
					ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
					m := spExecMock(
						name, ansSQL,
						[]mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
							{Type: uint16(mysql.FieldTypeVarString), Value: reqID},
						},
						[]mysql.ColumnEntry{
							{Name: "value", Value: "row-ans-rec"},
							{Name: "email", Value: maskedMail},
						},
						ts, int64(i+1),
					)
					m.Noise = []string{`^redacted@example\.invalid$`}
					if variant == "pii_answer_only" {
						m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
						m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: mysql.email"
						m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
					} else {
						m.Spec.Metadata[mocknoise.RedactionMetadataKey] = "v1"
					}
					if mocknoise.HasMaskedRequestValues(m) {
						t.Fatalf("setup bug: expected HasMaskedRequestValues=false for %s %s", variant, name)
					}
					allMocks = append(allMocks, m)
					poolNames = append(poolNames, name)
				}
				mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
					t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
				)

				slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()

				// 1-caller unrecorded refusal + recorded hit
				unrecReq1, unrecDC1 := spExecLive(ansSQL, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: "99999999-8888-4777-8666-000000000999"},
					{Type: uint16(mysql.FieldTypeVarString), Value: "55555555-6666-4777-8888-000000000999"},
				})
				if resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), unrecReq1, mm, unrecDC1); err != nil || (ok && resp != nil) {
					t.Fatalf("one3kans %s %s 1c unrecorded: want refused, got ok=%v row=%q err=%v", variant, state, ok, spRowCol0(resp), err)
				}
				recReq1, recDC1 := spExecLive(ansSQL, []mysql.Parameter{
					{Type: uint16(mysql.FieldTypeVarString), Value: recCust},
					{Type: uint16(mysql.FieldTypeVarString), Value: "44444444-5555-4666-8777-000000000001"},
				})
				if resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), recReq1, mm, recDC1); err != nil || !ok || spRowCol0(resp) != "row-ans-rec" {
					t.Fatalf("one3kans %s %s 1c recorded: want row-ans-rec, got ok=%v row=%q err=%v miss=%s", variant, state, ok, spRowCol0(resp), err, miss)
				}

				// 200 concurrent callers with distinct never-recorded customers -> 0 wrong rows
				start := make(chan struct{})
				var wg sync.WaitGroup
				var wrongCount atomic.Int64
				for c := 0; c < numCallers; c++ {
					wg.Add(1)
					go func(ci int) {
						defer wg.Done()
						<-start
						req, dc := spExecLive(ansSQL, []mysql.Parameter{
							{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("88888888-7777-4666-8555-%012d", ci+1)},
							{Type: uint16(mysql.FieldTypeVarString), Value: fmt.Sprintf("55555555-6666-4777-8888-%012d", ci+1)},
						})
						resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
						if err != nil {
							t.Errorf("caller %d err: %v", ci, err)
							return
						}
						if ok && resp != nil {
							wrongCount.Add(1)
						}
					}(c)
				}
				close(start)
				wg.Wait()
				if got := wrongCount.Load(); got != 0 {
					t.Fatalf("one3kans %s %s 200c: expected 0 wrong rows, got %d", variant, state, got)
				}
				if slowDelta := replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore; slowDelta != 0 {
					t.Fatalf("one3kans %s %s: expected 0 slow-path calls, got %d", variant, state, slowDelta)
				}
				if loads := diskLoads.Load(); loads > numRecs*2 {
					t.Fatalf("one3kans %s %s: excessive diskLoads=%d (limit %d)", variant, state, loads, numRecs*2)
				}
			})
		}

		t.Run("one3kmail/"+state, func(t *testing.T) {
			recCust := "33333333-4444-4555-8666-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				reqID := spDeterministicUUID(400000 + i)
				payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"%s"}`, reqID, recCust, maskedMail)
				name := fmt.Sprintf("one3kmail-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				req := mysql.Request{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
						Message: &mysql.StmtExecutePacket{
							StatementID: 1,
							Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
						},
					},
				}
				req.SetStoredQuery(jsonSQL)
				m := &models.Mock{
					Version: models.GetVersion(),
					Kind:    models.MySQL,
					Name:    name,
					Noise:   []string{`^redacted@example\.invalid$`},
					Spec: models.MockSpec{
						Metadata: map[string]string{
							"database":                     "shop",
							"connID":                       "c1",
							mocknoise.PIIMetadataKey:       "v1:deadbeef",
							mocknoise.PIINoiseMetadataKey:  "1",
							mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
						},
						MySQLRequests: []mysql.Request{req},
						MySQLResponses: []mysql.Response{{
							PacketBundle: mysql.PacketBundle{
								Header: &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 32, SequenceID: 1}, Type: "TextResultSet"},
								Message: &mysql.TextResultSet{
									Columns: []*mysql.ColumnDefinition41{{Name: "value", Type: byte(mysql.FieldTypeVarString)}},
									Rows:    []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "value", Value: "row-rec-cust"}}}},
								},
							},
						}},
						ReqTimestampMock: ts,
						ResTimestampMock: ts.Add(time.Millisecond),
					},
					TestModeInfo: models.TestModeInfo{ID: int(i + 1), SortOrder: int64(i + 1), Lifetime: models.LifetimeSession},
				}
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()

			// Phase 1: 200 concurrent callers with never-recorded customer UUIDs -> 0 foreign rows.
			startUnrec := make(chan struct{})
			var wgUnrec sync.WaitGroup
			var wrongCount atomic.Int64
			for c := 0; c < numCallers; c++ {
				wgUnrec.Add(1)
				go func(ci int) {
					defer wgUnrec.Done()
					<-startUnrec
					reqID := spDeterministicUUID(500000 + ci)
					unrecCust := spDeterministicUUID(800000 + ci)
					payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"live-%03d@corp.example"}`, reqID, unrecCust, ci+1)
					req, dc := spExecLive(jsonSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}})
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("unrec caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						wrongCount.Add(1)
					}
				}(c)
			}
			close(startUnrec)
			wgUnrec.Wait()
			if got := wrongCount.Load(); got != 0 {
				t.Fatalf("one3kmail %s unrecorded: expected 0 foreign rows, got %d", state, got)
			}

			// Phase 2: 200 concurrent callers with the RECORDED customer UUID + distinct
			// request_ids + live emails -> 200/200 exact row, 0 slow-path calls, bounded loads.
			startRec := make(chan struct{})
			var wgRec sync.WaitGroup
			var servedCount atomic.Int64
			for c := 0; c < numCallers; c++ {
				wgRec.Add(1)
				go func(ci int) {
					defer wgRec.Done()
					<-startRec
					reqID := spDeterministicUUID(600000 + ci)
					payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"live-rec-%03d@corp.example"}`, reqID, recCust, ci+1)
					req, dc := spExecLive(jsonSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}})
					resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("rec caller %d err: %v", ci, err)
						return
					}
					if !ok || spRowCol0(resp) != "row-rec-cust" {
						t.Errorf("rec caller %d want row-rec-cust, got ok=%v row=%q miss=%s", ci, ok, spRowCol0(resp), miss)
						return
					}
					servedCount.Add(1)
				}(c)
			}
			close(startRec)
			wgRec.Wait()
			if got := servedCount.Load(); got != numCallers {
				t.Fatalf("one3kmail %s recorded: expected %d served, got %d", state, numCallers, got)
			}
			if slowDelta := replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore; slowDelta != 0 {
				t.Fatalf("one3kmail %s: expected 0 slow-path calls, got %d", state, slowDelta)
			}
			if loads := diskLoads.Load(); loads > numRecs*8 {
				t.Fatalf("one3kmail %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*8)
			}
		})

		t.Run("single_col_masked_email/"+state, func(t *testing.T) {
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				name := fmt.Sprintf("onecol-email-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				m := spExecMock(
					name, oneColEmailSQL,
					[]mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: maskedMail}},
					[]mysql.ColumnEntry{{Name: "value", Value: "row-masked-email"}},
					ts, int64(i+1),
				)
				m.Noise = []string{`^redacted@example\.invalid$`}
				m.Spec.Metadata[mocknoise.PIIMetadataKey] = "v1:deadbeef"
				m.Spec.Metadata[mocknoise.PIINoiseMetadataKey] = "1"
				m.Spec.Metadata[mocknoise.PIIFieldsMetadataKey] = "email: mysql.email"
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			slowBefore := replayer.MySQLShapeBucketSlowPathCallsForTest()
			start := make(chan struct{})
			var wg sync.WaitGroup
			var served atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					liveEmail := fmt.Sprintf("user-%03d@corp.example", ci+1)
					req, dc := spExecLive(oneColEmailSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: liveEmail}})
					resp, ok, miss, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if !ok || spRowCol0(resp) != "row-masked-email" {
						t.Errorf("caller %d want row-masked-email, got ok=%v row=%q miss=%s", ci, ok, spRowCol0(resp), miss)
						return
					}
					served.Add(1)
				}(c)
			}
			close(start)
			wg.Wait()
			if got := served.Load(); got != numCallers {
				t.Fatalf("single_col_masked_email %s: expected %d served, got %d", state, numCallers, got)
			}
			if slowDelta := replayer.MySQLShapeBucketSlowPathCallsForTest() - slowBefore; slowDelta != 0 {
				t.Fatalf("single_col_masked_email %s: expected 0 slow-path calls (allSlotsUnsafe capped wave), got %d", state, slowDelta)
			}
			if loads := diskLoads.Load(); loads > numRecs*8 {
				t.Fatalf("single_col_masked_email %s: excessive diskLoads=%d (limit %d)", state, loads, numRecs*8)
			}
		})
	}
}

// TestMySQL_LegacyInDoubt_300Recs_200CallersOneSharedPass verifies that legacy
// recordings with keployPIIFields and empty Mock.Noise (so
// HasMaskedRequestValues is true and per-slot Noise indexing cannot run) still
// handle 200 concurrent callers with distinct never-recorded customer UUIDs in
// one shared batched pass with 0 foreign rows and bounded disk loads.
func TestMySQL_LegacyInDoubt_300Recs_200CallersOneSharedPass(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	liveNow := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	windows := []models.TestWindow{
		{TestCase: "tc-1", Start: t0, End: t0.Add(2 * time.Second)},
		{TestCase: "tc-2", Start: t0.Add(5 * time.Second), End: t0.Add(7 * time.Second)},
		{TestCase: "tc-3", Start: t0.Add(10 * time.Second), End: t0.Add(12 * time.Second)},
		{TestCase: "tc-4", Start: t0.Add(20 * time.Second), End: t0.Add(25 * time.Second)},
	}
	const (
		numRecs    = 300
		numCallers = 200
		jsonSQL    = "SELECT value FROM legacy_json_accounts WHERE payload = ?"
	)

	for _, openTest := range []bool{false, true} {
		state := "between"
		if openTest {
			state = "open"
		}
		t.Run("legacy_v31323_json/"+state, func(t *testing.T) {
			recCust := "33333333-4444-4555-8666-000000000001"
			var allMocks []*models.Mock
			var poolNames []string
			for i := 0; i < numRecs; i++ {
				reqID := fmt.Sprintf("44444444-5555-4666-8777-%012d", i+1)
				payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"masked-%03d@example.invalid"}`, reqID, recCust, i)
				name := fmt.Sprintf("legacy-indoubt-%04d", i)
				ts := t0.Add(13*time.Second + time.Duration(i)*time.Millisecond)
				req := mysql.Request{
					PacketBundle: mysql.PacketBundle{
						Header: &mysql.PacketInfo{Header: &mysql.Header{SequenceID: 0}, Type: "COM_STMT_EXECUTE"},
						Message: &mysql.StmtExecutePacket{
							StatementID: 1,
							Parameters:  []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}},
						},
					},
				}
				req.SetStoredQuery(jsonSQL)
				m := &models.Mock{
					Version: models.GetVersion(),
					Kind:    models.MySQL,
					Name:    name,
					Spec: models.MockSpec{
						Metadata: map[string]string{
							"database":                     "shop",
							"connID":                       "c1",
							mocknoise.PIIMetadataKey:       "v1:deadbeef",
							mocknoise.PIIFieldsMetadataKey: "email: mysql.email",
						},
						MySQLRequests: []mysql.Request{req},
						MySQLResponses: []mysql.Response{{
							PacketBundle: mysql.PacketBundle{
								Header: &mysql.PacketInfo{Header: &mysql.Header{PayloadLength: 32, SequenceID: 1}, Type: "TextResultSet"},
								Message: &mysql.TextResultSet{
									Columns: []*mysql.ColumnDefinition41{{Name: "value", Type: byte(mysql.FieldTypeVarString)}},
									Rows:    []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "value", Value: "row-legacy-cust"}}}},
								},
							},
						}},
						ReqTimestampMock: ts,
						ResTimestampMock: ts.Add(time.Millisecond),
					},
					TestModeInfo: models.TestModeInfo{ID: int(i + 1), SortOrder: int64(i + 1), Lifetime: models.LifetimeSession},
				}
				if !mocknoise.HasMaskedRequestValues(m) {
					t.Fatalf("setup bug: expected legacy mock to have HasMaskedRequestValues=true")
				}
				allMocks = append(allMocks, m)
				poolNames = append(poolNames, name)
			}
			mm, _, diskLoads, _ := setupMySQLBodyKeyDiskEnv(
				t, allMocks, poolNames, windows, t0, liveNow, openTest, 1,
			)

			start := make(chan struct{})
			var wg sync.WaitGroup
			var wrongCount atomic.Int64
			for c := 0; c < numCallers; c++ {
				wg.Add(1)
				go func(ci int) {
					defer wg.Done()
					<-start
					reqID := spDeterministicUUID(500000 + ci)
					unrecCust := spDeterministicUUID(800000 + ci)
					payload := fmt.Sprintf(`{"request_id":"%s","customer":"%s","email":"live-%03d@corp.example"}`, reqID, unrecCust, ci+1)
					req, dc := spExecLive(jsonSQL, []mysql.Parameter{{Type: uint16(mysql.FieldTypeVarString), Value: payload}})
					resp, ok, _, err := replayer.MatchForTest(ctx, zap.NewNop(), req, mm, dc)
					if err != nil {
						t.Errorf("caller %d err: %v", ci, err)
						return
					}
					if ok && resp != nil {
						wrongCount.Add(1)
					}
				}(c)
			}
			close(start)
			wg.Wait()
			if got := wrongCount.Load(); got != 0 {
				t.Fatalf("legacy in-doubt %s: expected 0 foreign rows, got %d", state, got)
			}
			if loads := diskLoads.Load(); loads > numRecs*8 {
				t.Fatalf("legacy in-doubt %s: 200 callers did per-caller walks: diskLoads=%d (limit %d)", state, loads, numRecs*8)
			}
		})
	}
}
